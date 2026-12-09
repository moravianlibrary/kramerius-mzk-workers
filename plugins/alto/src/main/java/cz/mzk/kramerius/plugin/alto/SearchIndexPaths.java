package cz.mzk.kramerius.plugin.alto;

import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.common.SolrDocument;

import java.io.IOException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/**
 * Looks up {@code own_pid_path} and {@code own_model_path} in the Kramerius search index. A page's FOXML does not
 * name its parents, its parents name it, so the index is the only place that has the path of a single object.
 * Not {@code pid_paths}, which also has the paths through collections.
 */
public class SearchIndexPaths implements AltoHarvester.ObjectPaths {

    private final SolrClient solrClient;
    private final String collection;
    private final String login;
    private final String password;

    /**
     * @param login null when the search index needs no authentication
     */
    public SearchIndexPaths(SolrClient solrClient, String collection, String login, String password) {
        this.solrClient = solrClient;
        this.collection = collection;
        this.login = login;
        this.password = password;
    }

    /**
     * One request for all of them. POST, because 500 PIDs do not fit in a URL.
     */
    @Override
    public Map<String, AltoHarvester.ObjectPath> get(Collection<String> pids) throws IOException, SolrServerException {
        SolrQuery query = new SolrQuery("{!terms f=pid}" + String.join(",", pids));
        query.setFields("pid", "own_pid_path", "own_model_path");
        query.setRows(pids.size());
        QueryRequest request = new QueryRequest(query, SolrRequest.METHOD.POST);
        if (login != null) {
            request.setBasicAuthCredentials(login, password);
        }

        Map<String, AltoHarvester.ObjectPath> paths = new HashMap<>();
        for (SolrDocument doc : request.process(solrClient, collection).getResults()) {
            paths.put((String) doc.getFieldValue("pid"), new AltoHarvester.ObjectPath(
                    (String) doc.getFieldValue("own_pid_path"), (String) doc.getFieldValue("own_model_path")));
        }
        return paths;
    }
}
