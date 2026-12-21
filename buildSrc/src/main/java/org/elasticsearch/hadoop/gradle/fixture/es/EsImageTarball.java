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

import groovy.json.JsonSlurper;
import org.apache.commons.compress.archivers.ArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.gradle.api.GradleException;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPInputStream;

/**
 * Reads the image name from a {@code docker save} tarball without loading it.
 */
final class EsImageTarball {

    private EsImageTarball() {}

    @SuppressWarnings("unchecked")
    static String repoTag(Path tarball) throws IOException {
        try (InputStream in = new GZIPInputStream(Files.newInputStream(tarball)); TarArchiveInputStream tar = new TarArchiveInputStream(in)) {
            ArchiveEntry entry;
            while ((entry = tar.getNextEntry()) != null) {
                if (entry.getName().equals("manifest.json")) {
                    String json = new String(tar.readAllBytes(), StandardCharsets.UTF_8);
                    List<Map<String, Object>> manifest = (List<Map<String, Object>>) new JsonSlurper().parseText(json);
                    List<String> tags = (List<String>) manifest.get(0).get("RepoTags");
                    if (tags != null && tags.isEmpty() == false) {
                        return tags.get(0);
                    }
                }
            }
        }
        throw new GradleException("No image tag found in " + tarball);
    }
}
