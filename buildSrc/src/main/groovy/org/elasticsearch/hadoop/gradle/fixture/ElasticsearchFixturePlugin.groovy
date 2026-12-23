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

package org.elasticsearch.hadoop.gradle.fixture

import org.elasticsearch.hadoop.gradle.fixture.es.EsCluster
import org.elasticsearch.hadoop.gradle.fixture.es.EsClusterService
import org.gradle.api.Plugin
import org.gradle.api.Project
import org.gradle.api.tasks.testing.Test

/**
 * Stands up a single node Elasticsearch cluster in Docker for the project's integration tests
 * ({@code integrationTest*} tasks).
 *
 * The cluster is configured through the {@code esCluster} extension. The Elasticsearch version defaults to
 * the version in {@code esh-version.properties} and can be overridden with {@code -Pes.version}.
 * Set {@code -Ptests.fixture.es.enable=false} to run against your own cluster instead.
 */
class ElasticsearchFixturePlugin implements Plugin<Project> {

    @Override
    void apply(Project project) {
        String version = project.hasProperty("es.version") ? project.getProperty("es.version") : project.elasticsearchVersion

        EsCluster cluster = project.extensions.create("esCluster", EsCluster)
        cluster.version.set(version)
        cluster.service = project.gradle.sharedServices.registerIfAbsent(
                "esCluster" + project.path.replace(':', '_'), EsClusterService) { spec ->
            spec.parameters.clusterName.set(project.path == ':' ? 'root' : project.path.substring(1).replace(':', '-'))
            spec.parameters.version.set(cluster.version)
            spec.parameters.settings.set(cluster.settings)
            spec.parameters.systemProperties.set(cluster.systemProperties)
            spec.parameters.extraConfigFiles.set(cluster.extraConfigFiles)
            spec.parameters.users.set(cluster.users)
        }

        cluster.setting("node.roles", "master,data,ingest")
        cluster.user(username: 'elastic-admin', password: 'elastic-password', role: 'superuser')

        // Optionally allow user to disable the fixture
        def useFixture = Boolean.parseBoolean(project.findProperty("tests.fixture.es.enable") ?: "true")
        def integrationTestTasks = project.tasks.withType(Test).matching { it.name.startsWith('integrationTest') }
        if (useFixture) {
            integrationTestTasks.configureEach { Test t -> cluster.usedByTest(t) }
        } else {
            integrationTestTasks.configureEach { it.systemProperty("test.disable.local.es", "true") }
        }
    }
}
