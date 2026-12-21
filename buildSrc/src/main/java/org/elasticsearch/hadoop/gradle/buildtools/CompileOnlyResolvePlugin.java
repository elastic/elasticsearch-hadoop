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

package org.elasticsearch.hadoop.gradle.buildtools;

import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.artifacts.Configuration;
import org.gradle.api.plugins.JavaPlugin;

/**
 * Adds a resolvable configuration that extends {@code compileOnly}, since {@code compileOnly} itself cannot be resolved.
 */
public class CompileOnlyResolvePlugin implements Plugin<Project> {
    public static final String RESOLVEABLE_COMPILE_ONLY_CONFIGURATION_NAME = "resolveableCompileOnly";

    @Override
    public void apply(Project project) {
        project.getPlugins().withType(JavaPlugin.class, javaPlugin -> {
            var configurations = project.getConfigurations();
            Configuration compileOnly = configurations.getByName(JavaPlugin.COMPILE_ONLY_CONFIGURATION_NAME);
            Configuration compileClasspath = configurations.getByName(JavaPlugin.COMPILE_CLASSPATH_CONFIGURATION_NAME);
            configurations.create(RESOLVEABLE_COMPILE_ONLY_CONFIGURATION_NAME, c -> {
                c.setCanBeConsumed(false);
                c.setCanBeResolved(true);
                c.extendsFrom(compileOnly);
                c.attributes(attrs -> {
                    for (var key : compileClasspath.getAttributes().keySet()) {
                        @SuppressWarnings("unchecked")
                        var typedKey = (org.gradle.api.attributes.Attribute<Object>) key;
                        attrs.attribute(typedKey, compileClasspath.getAttributes().getAttribute(typedKey));
                    }
                });
            });
        });
    }
}
