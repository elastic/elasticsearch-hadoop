/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.elasticsearch.hadoop.gradle.fixture.es;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import org.gradle.api.GradleException;
import org.gradle.api.logging.Logger;
import org.gradle.api.logging.Logging;
import org.gradle.api.provider.MapProperty;
import org.gradle.api.provider.Property;
import org.gradle.api.services.BuildService;
import org.gradle.api.services.BuildServiceParameters;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * A single node Elasticsearch cluster running in Docker, started on first use and stopped when the build finishes.
 *
 * The node binds its HTTP port to a fixed port on 127.0.0.1 and publishes that address, so clients that sniff
 * the cluster (es-hadoop does by default) reach the node from the host.
 */
public abstract class EsClusterService implements BuildService<EsClusterService.Params>, AutoCloseable {

    public interface Params extends BuildServiceParameters {
        Property<String> getClusterName();

        Property<String> getVersion();

        MapProperty<String, String> getSettings();

        MapProperty<String, String> getSystemProperties();

        /** Config file name to absolute host path. */
        MapProperty<String, String> getExtraConfigFiles();

        /** User name to "password:role". */
        MapProperty<String, String> getUsers();
    }

    public static final String CONFIG_DIR = "/usr/share/elasticsearch/config";
    static final String ELASTIC_PASSWORD = "elastic-password";
    private static final int HTTP_PORT = 9200;
    private static final Logger LOGGER = Logging.getLogger(EsClusterService.class);

    private GenericContainer<?> container;
    private int hostPort;

    /** @return the {@code host:port} of the node's HTTP interface, starting the node if needed. */
    public synchronized String httpSocketURI() {
        start();
        return "127.0.0.1:" + hostPort;
    }

    public synchronized void start() {
        if (container != null) {
            return;
        }
        EsDockerImage.withBuildSrcClassLoader(() -> {
            doStart();
            return null;
        });
    }

    private void doStart() {
        Params params = getParameters();
        String version = params.getVersion().get();
        String image = EsDockerImage.resolve(version);
        hostPort = freePort();

        Map<String, String> settings = new LinkedHashMap<>(baseSettings(params.getClusterName().get()));
        settings.putAll(params.getSettings().get());
        settings.put("http.publish_host", "127.0.0.1");
        settings.put("http.publish_port", Integer.toString(hostPort));

        String heap = System.getProperty("tests.heap.size", "512m");
        String javaOpts = "-Xms" + heap + " -Xmx" + heap + params.getSystemProperties().get().entrySet().stream()
            .map(e -> " -D" + e.getKey() + "=" + e.getValue())
            .collect(Collectors.joining());

        GenericContainer<?> c = new GenericContainer<>(DockerImageName.parse(image));
        c.withEnv("ES_JAVA_OPTS", javaOpts)
            .withEnv("ELASTIC_PASSWORD", ELASTIC_PASSWORD)
            .withExposedPorts(HTTP_PORT)
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", hostPort), ExposedPort.tcp(HTTP_PORT))))
            .waitingFor(Wait.forHttp("/_cluster/health?wait_for_status=yellow")
                .forPort(HTTP_PORT)
                .withBasicCredentials("elastic", ELASTIC_PASSWORD)
                .forStatusCode(200)
                .withStartupTimeout(Duration.ofMinutes(3)));
        // Settings are passed as environment variables, which the Elasticsearch Docker image turns into node settings.
        settings.forEach(c::withEnv);
        params.getExtraConfigFiles().get().forEach((name, path) ->
            c.withCopyFileToContainer(MountableFile.forHostPath(Paths.get(path), 0644), CONFIG_DIR + "/" + name));

        LOGGER.lifecycle("Starting Elasticsearch {} ({}) for {} on 127.0.0.1:{}", version, image, params.getClusterName().get(), hostPort);
        try {
            c.start();
        } catch (RuntimeException e) {
            String logs = "";
            try {
                logs = c.getLogs();
            } catch (RuntimeException ignored) {
                // container may not exist
            }
            c.stop();
            throw new GradleException("Elasticsearch " + version + " failed to start:\n" + logs, e);
        }
        container = c;
        params.getUsers().get().forEach(this::createUser);
    }

    private void createUser(String user, String passwordAndRole) {
        int i = passwordAndRole.lastIndexOf(':');
        String password = passwordAndRole.substring(0, i);
        String role = passwordAndRole.substring(i + 1);
        String body = "{\"password\":\"" + password + "\",\"roles\":[\"" + role + "\"]}";
        String auth = Base64.getEncoder().encodeToString(("elastic:" + ELASTIC_PASSWORD).getBytes(StandardCharsets.UTF_8));
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + hostPort + "/_security/user/" + user))
            .header("Authorization", "Basic " + auth)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
        try {
            HttpResponse<String> response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new GradleException("Failed to create user " + user + ": HTTP " + response.statusCode() + " " + response.body());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new GradleException("Interrupted while creating user " + user, e);
        }
    }

    /** Defaults matching what the Elasticsearch testclusters plugin configured. */
    private static Map<String, String> baseSettings(String clusterName) {
        Map<String, String> s = new LinkedHashMap<>();
        s.put("cluster.name", clusterName);
        s.put("discovery.type", "single-node");
        s.put("xpack.security.enabled", "true");
        s.put("xpack.security.http.ssl.enabled", "false");
        s.put("xpack.security.transport.ssl.enabled", "false");
        s.put("cluster.routing.allocation.disk.watermark.low", "1b");
        s.put("cluster.routing.allocation.disk.watermark.high", "1b");
        s.put("cluster.routing.allocation.disk.watermark.flood_stage", "1b");
        s.put("script.disable_max_compilations_rate", "true");
        s.put("indices.breaker.total.use_real_memory", "false");
        s.put("cluster.deprecation_indexing.enabled", "false");
        s.put("node.processors", "2");
        s.put("action.destructive_requires_name", "false");
        return s;
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void close() {
        if (container != null) {
            GenericContainer<?> c = container;
            container = null;
            EsDockerImage.withBuildSrcClassLoader(() -> {
                c.stop();
                return null;
            });
        }
    }
}
