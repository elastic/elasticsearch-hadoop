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

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.exception.NotFoundException;
import groovy.json.JsonSlurper;
import org.gradle.api.GradleException;
import org.gradle.api.logging.Logger;
import org.gradle.api.logging.Logging;
import org.testcontainers.DockerClientFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Resolves the Elasticsearch Docker image used by integration tests.
 *
 * <ul>
 *   <li>Snapshot versions ({@code -SNAPSHOT}) are loaded from the image tarball of the latest DRA snapshot build
 *       ({@code artifacts-snapshot.elastic.co}).</li>
 *   <li>Release versions are pulled from {@code docker.elastic.co}. If the version is not published there yet
 *       (e.g. during a release), the image tarball of the DRA staging build ({@code artifacts-staging.elastic.co})
 *       is used instead.</li>
 * </ul>
 *
 * DRA images are tagged locally with their build id, so an image is only downloaded once per DRA build.
 */
public final class EsDockerImage {

    private static final Logger LOGGER = Logging.getLogger(EsDockerImage.class);

    static final String REGISTRY_IMAGE = "docker.elastic.co/elasticsearch/elasticsearch";
    static final String LOCAL_IMAGE = "elasticsearch-hadoop-test/elasticsearch";
    static final String SNAPSHOT_DRA = "https://artifacts-snapshot.elastic.co";
    static final String STAGING_DRA = "https://artifacts-staging.elastic.co";

    private static final Map<String, String> RESOLVED = new ConcurrentHashMap<>();
    private static final HttpClient HTTP = HttpClient.newBuilder()
        .followRedirects(HttpClient.Redirect.NORMAL)
        .connectTimeout(Duration.ofSeconds(30))
        .build();

    private EsDockerImage() {}

    /**
     * @return a locally available image name for the given Elasticsearch version.
     */
    public static String resolve(String version) {
        // Serialized across all clusters of the build so the same image is only downloaded once.
        synchronized (EsDockerImage.class) {
            return withBuildSrcClassLoader(() -> RESOLVED.computeIfAbsent(version, EsDockerImage::doResolve));
        }
    }

    /**
     * Testcontainers finds its Docker client strategies with the thread context class loader, which inside Gradle
     * cannot see buildSrc classes. Run Testcontainers code with the buildSrc class loader instead.
     */
    static <T> T withBuildSrcClassLoader(java.util.function.Supplier<T> action) {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(EsDockerImage.class.getClassLoader());
        try {
            return action.get();
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    private static String doResolve(String version) {
        DockerClient docker = DockerClientFactory.instance().client();
        if (version.endsWith("-SNAPSHOT")) {
            return loadFromDra(docker, SNAPSHOT_DRA, version);
        }
        String registryImage = REGISTRY_IMAGE + ":" + version;
        if (imageExists(docker, registryImage)) {
            return registryImage;
        }
        try {
            LOGGER.lifecycle("Pulling Elasticsearch image {}", registryImage);
            docker.pullImageCmd(REGISTRY_IMAGE).withTag(version).start().awaitCompletion(30, TimeUnit.MINUTES);
            if (imageExists(docker, registryImage)) {
                return registryImage;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new GradleException("Interrupted while pulling " + registryImage, e);
        } catch (RuntimeException e) {
            LOGGER.lifecycle("Could not pull {} ({}), falling back to the DRA staging build", registryImage, e.getMessage());
        }
        return loadFromDra(docker, STAGING_DRA, version);
    }

    @SuppressWarnings("unchecked")
    private static String loadFromDra(DockerClient docker, String draBaseUrl, String version) {
        String latestUrl = draBaseUrl + "/elasticsearch/latest/" + version + ".json";
        Map<String, Object> latest = (Map<String, Object>) new JsonSlurper().parseText(get(latestUrl));
        String buildId = (String) latest.get("build_id");
        String localImage = LOCAL_IMAGE + ":" + buildId;
        if (imageExists(docker, localImage)) {
            LOGGER.info("Using cached Elasticsearch image {}", localImage);
            return localImage;
        }

        Map<String, Object> manifest = (Map<String, Object>) new JsonSlurper().parseText(get((String) latest.get("manifest_url")));
        Map<String, Object> projects = (Map<String, Object>) manifest.get("projects");
        Map<String, Object> packages = (Map<String, Object>) ((Map<String, Object>) projects.get("elasticsearch")).get("packages");
        String packageName = "elasticsearch-" + version + "-docker-image-" + dockerArchitecture() + ".tar.gz";
        Map<String, Object> pkg = (Map<String, Object>) packages.get(packageName);
        if (pkg == null) {
            throw new GradleException("DRA build " + buildId + " (" + latestUrl + ") has no package " + packageName);
        }
        String url = (String) pkg.get("url");

        Path tarball = null;
        try {
            tarball = Files.createTempFile("elasticsearch-" + buildId, ".tar.gz");
            LOGGER.lifecycle("Downloading Elasticsearch image {}", url);
            HttpResponse<Path> response = HTTP.send(HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofFile(tarball));
            if (response.statusCode() != 200) {
                throw new GradleException("Failed to download " + url + ": HTTP " + response.statusCode());
            }
            String loadedImage = EsImageTarball.repoTag(tarball);
            try (InputStream in = Files.newInputStream(tarball)) {
                docker.loadImageCmd(in).exec();
            }
            docker.tagImageCmd(loadedImage, LOCAL_IMAGE, buildId).exec();
            LOGGER.lifecycle("Loaded Elasticsearch image {} as {}", loadedImage, localImage);
            return localImage;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load Elasticsearch image from " + url + ": " + e, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new GradleException("Interrupted while downloading " + url, e);
        } finally {
            if (tarball != null) {
                try {
                    Files.deleteIfExists(tarball);
                } catch (IOException ignored) {
                    // best effort
                }
            }
        }
    }

    private static boolean imageExists(DockerClient docker, String image) {
        try {
            docker.inspectImageCmd(image).exec();
            return true;
        } catch (NotFoundException e) {
            return false;
        }
    }

    private static String get(String url) {
        try {
            HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new GradleException("Failed to fetch " + url + ": HTTP " + response.statusCode());
            }
            return response.body();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to fetch " + url, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new GradleException("Interrupted while fetching " + url, e);
        }
    }

    static String dockerArchitecture() {
        String arch = System.getProperty("os.arch", "");
        return arch.equals("aarch64") || arch.equals("arm64") ? "arm64" : "amd64";
    }
}
