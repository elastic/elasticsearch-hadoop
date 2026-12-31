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

import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.elasticsearch.hadoop.EsHadoopIllegalArgumentException;
import org.elasticsearch.hadoop.mr.EsOutputFormat;
import org.elasticsearch.hadoop.mr.HadoopCfgUtils;
import org.junit.Test;

import static org.elasticsearch.hadoop.hive.HiveConstants.TABLE_LOCATION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class EsStorageHandlerTest {

    /**
     * The write path stores the committer under the old-API key {@code mapred.output.committer.class}, which engines
     * such as Tez instantiate and cast to {@link org.apache.hadoop.mapred.OutputCommitter} during vertex init. The
     * configured class must therefore be an old-API committer; configuring the new-API
     * {@link org.apache.hadoop.mapreduce.OutputCommitter} subtype broke Tez (issue #2533).
     */
    @Test
    public void outputCommitterIsOldApiForTezCompatibility() throws Exception {
        EsStorageHandler handler = new EsStorageHandler();
        handler.setConf(new Configuration());

        Properties props = new Properties();
        props.setProperty(TABLE_LOCATION, "some-table");
        TableDesc tableDesc = new TableDesc();
        tableDesc.setProperties(props);

        Map<String, String> jobProperties = new HashMap<String, String>();
        handler.configureOutputJobProperties(tableDesc, jobProperties);

        String committer = HadoopCfgUtils.getOutputCommitterClass(handler.getConf());
        assertEquals(EsOutputFormat.EsOldAPIOutputCommitter.class.getName(), committer);
        assertTrue("committer must be an old-API org.apache.hadoop.mapred.OutputCommitter",
                org.apache.hadoop.mapred.OutputCommitter.class.isAssignableFrom(Class.forName(committer)));
    }

    @Test
    public void authorizationUriOnlyUsesTableAndTargetSettings() throws Exception {
        EsStorageHandler handler = new EsStorageHandler();
        Table table = new Table();
        table.setCatName("hive");
        table.setDbName("sales");
        table.setTableName("orders");
        table.putToParameters("es.nodes", "[::1]:9200,es2");
        table.putToParameters("es.resource", "orders-{date|yyyy.MM.dd}");
        table.putToParameters("es.query", "{\"query\":{\"match_all\":{}}}");
        table.putToParameters("es.net.http.auth.pass", "secret");
        URI uri = handler.getURIForAuth(table);
        assertEquals("esstoragehandler://hive/catalog=hive/db=sales/table=orders/nodes=%5B%3A%3A1%5D%3A9200%2Ces2"
                + "/port=9200/ssl=false/prefix=/read=orders-%7Bdate%7Cyyyy.MM.dd%7D/write=orders-%7Bdate%7Cyyyy.MM.dd%7D",
                uri.toString());

        table.putToParameters("es.query", "?q=foo");
        table.putToParameters("es.net.http.auth.pass", "another secret");
        assertEquals(uri, handler.getURIForAuth(table));
        table.setDbName("other");
        assertNotEquals(uri, handler.getURIForAuth(table));
        table.setDbName("sales");
        table.setCatName("another");
        assertNotEquals(uri, handler.getURIForAuth(table));
        table.setCatName("hive");
        table.putToParameters("es.resource.write", "other");
        assertNotEquals(uri, handler.getURIForAuth(table));
    }

    @Test
    public void authorizationUriUsesTableThenSerdeThenConfiguration() throws Exception {
        EsStorageHandler handler = new EsStorageHandler();
        Configuration conf = new Configuration(false);
        conf.set("es.nodes", "es1");
        conf.set("es.port", "9243");
        conf.set("es.net.ssl", "true");
        conf.set("es.nodes.path.prefix", "/proxy");
        handler.setConf(conf);
        int size = conf.size();
        Table table = new Table();
        table.setDbName("sales");
        table.setTableName("a/b +%");
        SerDeInfo serde = new SerDeInfo();
        serde.putToParameters("es.resource", "archive");
        serde.putToParameters("es.nodes", "es2");
        table.setSd(new StorageDescriptor());
        table.getSd().setSerdeInfo(serde);
        table.putToParameters("es.nodes", "es3");
        table.putToParameters("es.resource.read", "orders/?q=private");
        assertEquals("esstoragehandler://hive/catalog=/db=sales/table=a%2Fb%20%2B%25/nodes=es3"
                + "/port=9243/ssl=true/prefix=%2Fproxy/read=orders%2F/write=archive", handler.getURIForAuth(table).toString());
        assertEquals(size, conf.size());
    }

    @Test(expected = EsHadoopIllegalArgumentException.class)
    public void authorizationUriRejectsNodeUserInfo() throws Exception {
        Table table = new Table();
        table.setDbName("sales");
        table.setTableName("orders");
        table.putToParameters("es.nodes", "https://user:password@example.org");
        new EsStorageHandler().getURIForAuth(table);
    }
}
