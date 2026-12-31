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
package org.elasticsearch.hadoop.hive;

import java.util.Arrays;
import java.util.Collections;
import java.util.Properties;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.serde2.AbstractSerDe;
import org.apache.hadoop.io.ArrayWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.MapWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class EsSerDeTest {

    @Test
    public void bothInitializationMethodsSupportDeserialization() throws Exception {
        Properties table = new Properties();
        table.setProperty("columns", "name");
        table.setProperty("columns.types", "string");
        MapWritable row = new MapWritable();
        row.put(new Text("name"), new Text("Ada"));

        EsSerDe legacy = new EsSerDe();
        legacy.initialize(null, table);
        assertEquals(Arrays.asList(new Text("Ada")), legacy.deserialize(row));

        AbstractSerDe serde = new EsSerDe();
        serde.initialize(new Configuration(false), table, null);
        assertEquals(Arrays.asList(new Text("Ada")), serde.deserialize(row));
        assertEquals("struct<name:string>", serde.getObjectInspector().getTypeName());

        // Hive 4 also exposes the schema through AbstractSerDe itself.
        try {
            assertEquals(Arrays.asList("name"), AbstractSerDe.class.getMethod("getColumnNames").invoke(serde));
        } catch (NoSuchMethodException e) {
            // Hive 3 has no column metadata getters.
        }
    }

    @Test
    public void deserializesNestedFieldsInSchemaOrder() throws Exception {
        Properties table = new Properties();
        table.setProperty("columns", "people,stats,missing");
        table.setProperty("columns.types", "array<struct<name:string,age:int>>:map<string,int>:string");
        table.setProperty("es.mapping.names", "people:team.members");
        EsSerDe serde = new EsSerDe();
        serde.initialize(null, table, null);

        MapWritable person = new MapWritable();
        person.put(new Text("age"), new IntWritable(42));
        person.put(new Text("name"), new Text("Ada"));
        MapWritable team = new MapWritable();
        team.put(new Text("members"), new ArrayWritable(MapWritable.class, new Writable[] { person }));
        MapWritable stats = new MapWritable();
        stats.put(new Text("count"), new IntWritable(1));
        MapWritable row = new MapWritable();
        row.put(new Text("team"), team);
        row.put(new Text("stats"), stats);

        assertEquals(Arrays.asList(Collections.singletonList(Arrays.asList(new Text("Ada"), new IntWritable(42))),
                Collections.singletonMap(new Text("count"), new IntWritable(1)), null), serde.deserialize(row));
    }

    @Test
    public void wrapsRawJsonInTheMappedColumn() throws Exception {
        Properties table = new Properties();
        table.setProperty("columns", "payload");
        table.setProperty("columns.types", "string");
        table.setProperty("es.output.json", "true");
        table.setProperty("es.mapping.names", "payload:source");
        EsSerDe serde = new EsSerDe();
        serde.initialize(null, table, null);
        Text json = new Text("{\"id\":1}");
        assertEquals(Collections.singletonList(json), serde.deserialize(json));
    }
}
