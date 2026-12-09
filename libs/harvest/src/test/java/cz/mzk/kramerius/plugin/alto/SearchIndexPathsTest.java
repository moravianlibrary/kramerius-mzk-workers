package cz.mzk.kramerius.plugin.alto;

import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.util.NamedList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class SearchIndexPathsTest {

    @Test
    void looksUpAllPidsInOnePostRequest() throws Exception {
        SolrRequest<?>[] sent = new SolrRequest<?>[1];
        String[] sentCollection = new String[1];
        SolrClient search = new SolrClient() {
            @Override
            public NamedList<Object> request(SolrRequest request, String collection) {
                sent[0] = request;
                sentCollection[0] = collection;
                SolrDocument page = new SolrDocument();
                page.setField("pid", "uuid:a");
                page.setField("own_pid_path", "uuid:r/uuid:a");
                page.setField("own_model_path", "monograph/page");
                SolrDocumentList results = new SolrDocumentList();
                results.add(page);
                NamedList<Object> response = new NamedList<>();
                response.add("response", results);
                return response;
            }

            @Override
            public void close() {
            }
        };

        Map<String, AltoHarvester.ObjectPath> paths = new SearchIndexPaths(search, "search", "user", "secret")
                .get(List.of("uuid:a", "uuid:b"));

        assertEquals(Map.of("uuid:a", new AltoHarvester.ObjectPath("uuid:r/uuid:a", "monograph/page")), paths);
        assertEquals("search", sentCollection[0]);
        assertEquals(SolrRequest.METHOD.POST, sent[0].getMethod());
        assertEquals("{!terms f=pid}uuid:a,uuid:b", sent[0].getParams().get("q"));
        assertEquals("pid,own_pid_path,own_model_path", sent[0].getParams().get("fl"));
        assertEquals("2", sent[0].getParams().get("rows"));
        assertEquals("user", sent[0].getBasicAuthUser());
    }
}
