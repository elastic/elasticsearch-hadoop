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

import org.gradle.api.Task;
import org.gradle.api.provider.MapProperty;
import org.gradle.api.provider.Property;
import org.gradle.api.provider.Provider;
import org.gradle.api.tasks.testing.Test;

import java.io.File;
import java.util.List;
import java.util.Map;

/**
 * Project-level configuration of the Elasticsearch test cluster ({@code esCluster { ... }}).
 */
public abstract class EsCluster {

    public static final String CONFIG_DIR = EsClusterService.CONFIG_DIR;

    private Provider<EsClusterService> service;

    public abstract Property<String> getVersion();

    public abstract MapProperty<String, String> getSettings();

    public abstract MapProperty<String, String> getSystemProperties();

    public abstract MapProperty<String, String> getExtraConfigFiles();

    public abstract MapProperty<String, String> getUsers();

    void setService(Provider<EsClusterService> service) {
        this.service = service;
    }

    public Provider<EsClusterService> getService() {
        return service;
    }

    public void setting(String key, Object value) {
        getSettings().put(key, String.valueOf(value));
    }

    public void systemProperty(String key, Object value) {
        getSystemProperties().put(key, String.valueOf(value));
    }

    /** Copies a host file into the node's config directory. */
    public void extraConfigFile(String name, File file) {
        getExtraConfigFiles().put(name, file.getAbsolutePath());
    }

    /** Adds a native realm user, e.g. {@code user(username: 'x', password: 'y', role: 'superuser')}. */
    public void user(Map<String, String> spec) {
        getUsers().put(spec.get("username"), spec.get("password") + ":" + spec.getOrDefault("role", "superuser"));
    }

    /** @return {@code host:port} of the node, starting it if needed. Only call at execution time. */
    public String getHttpSocketURI() {
        return service.get().httpSocketURI();
    }

    /** Makes the task start the cluster before it runs. */
    public void usedBy(Task task) {
        Provider<EsClusterService> s = service;
        task.usesService(s);
        task.doFirst(t -> s.get().start());
    }

    /** Makes the test task start the cluster and pass its address as {@code tests.rest.cluster}. */
    public void usedByTest(Test test) {
        Provider<EsClusterService> s = service;
        test.usesService(s);
        // The cluster is shared and its contents are not tracked, so never take results from the build cache.
        test.getOutputs().doNotCacheIf("Uses a shared Elasticsearch cluster", t -> true);
        test.getJvmArgumentProviders().add(() -> List.of("-Dtests.rest.cluster=" + s.get().httpSocketURI()));
    }
}
