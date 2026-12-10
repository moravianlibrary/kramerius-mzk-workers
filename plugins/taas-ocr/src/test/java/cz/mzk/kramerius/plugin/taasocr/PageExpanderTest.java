package cz.mzk.kramerius.plugin.taasocr;

import cz.osdd.taas.client.DomainInfo;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class PageExpanderTest {

    private final FakeSearch search = new FakeSearch();

    @Test
    void pagesStayPagesAndOtherObjectsBecomeTheirPages() throws Exception {
        search.object("uuid:page", "page", "uuid:mono/uuid:page");
        search.object("uuid:volume", "periodicalvolume", "uuid:per/uuid:volume");
        search.object("uuid:article", "article", "uuid:per/uuid:volume/uuid:issue/uuid:article");
        search.object("uuid:monograph", "monograph", "uuid:monograph");
        // Two pages of the first cursor page, one of the second
        search.pagesUnder.put("uuid:per/uuid:volume/", List.of(List.of("uuid:p1", "uuid:page"), List.of("uuid:p2")));
        Map<String, String> problems = new LinkedHashMap<>();

        List<String> pages = new PageExpander(search, "search", "compositeId", "user", "secret")
                .pages(List.of("uuid:page", "uuid:volume", "uuid:missing", "uuid:article", "uuid:monograph"), problems);

        assertEquals(List.of("uuid:page", "uuid:p1", "uuid:p2"), pages);
        assertEquals(Map.of("uuid:missing", "not in the search index", "uuid:article", "no pages under article",
                "uuid:monograph", "no pages under monograph"), problems);

        SolrParams lookup = search.requests.get(0).getParams();
        assertEquals("{!terms f=pid}uuid:page,uuid:volume,uuid:missing,uuid:article,uuid:monograph", lookup.get("q"));
        SolrParams expansion = search.requests.get(1).getParams();
        assertArrayEquals(new String[]{"model:page", "{!prefix f=own_pid_path v=$path}"}, expansion.getParams("fq"));
        assertEquals("uuid:per/uuid:volume/", expansion.get("path"));
        assertEquals("compositeId asc", expansion.get("sort"));
        assertTrue(search.requests.stream().allMatch(r -> r.getMethod() == SolrRequest.METHOD.POST && "user".equals(r.getBasicAuthUser())));
    }

    @Test
    void parsesPids() {
        assertEquals(List.of("uuid:a", "uuid:b", "uuid:c"), PageExpander.parsePids(" uuid:a;uuid:b,\nuuid:c uuid:a "));
        assertThrows(IllegalArgumentException.class, () -> PageExpander.parsePids(" ; "));
        assertThrows(IllegalArgumentException.class, () -> PageExpander.parsePids("uuid:a,12345"));
        assertThrows(IllegalArgumentException.class, () -> PageExpander.parsePids(null));
    }

    @Test
    void parsesOptions() {
        assertNull(TaasOcrStarter.parseOptions(null));
        assertNull(TaasOcrStarter.parseOptions(" "));
        assertEquals(Map.of("alto_profile", "basic"), TaasOcrStarter.parseOptions("{\"alto_profile\": \"basic\"}"));
        assertThrows(IllegalArgumentException.class, () -> TaasOcrStarter.parseOptions("[1]"));
        assertThrows(IllegalArgumentException.class, () -> TaasOcrStarter.parseOptions("{broken"));
    }

    @Test
    void reindexesUnlessToldNotTo() {
        assertTrue(TaasOcrStarter.parseReindex(null));
        assertTrue(TaasOcrStarter.parseReindex(" True "));
        assertFalse(TaasOcrStarter.parseReindex("false"));
        assertThrows(IllegalArgumentException.class, () -> TaasOcrStarter.parseReindex("no"));
    }

    @Test
    void requiresADomainWithAltoAndText() {
        List<DomainInfo> domains = List.of(
                new DomainInfo("kramarky", null, null, List.of("alto", "txt"), null, null),
                new DomainInfo("lines", null, null, List.of("txt"), null, null));

        TaasOcr.requireDomain(domains, "kramarky");
        assertThrows(IllegalArgumentException.class, () -> TaasOcr.requireDomain(domains, "lines"));
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> TaasOcr.requireDomain(domains, "other"));
        assertTrue(e.getMessage().contains("kramarky, lines"));
    }

    @Test
    void imageExtensionsAreWhatTaasAccepts() throws Exception {
        assertEquals(".jpg", AkubraPages.extension("image/jpeg; charset=binary"));
        assertEquals(".tif", AkubraPages.extension("image/tiff"));
        assertThrows(java.io.IOException.class, () -> AkubraPages.extension("image/jp2"));
        assertThrows(java.io.IOException.class, () -> AkubraPages.extension(null));
    }

    private static class FakeSearch extends SolrClient {
        final List<SolrRequest<?>> requests = new ArrayList<>();
        final Map<String, SolrDocument> objects = new LinkedHashMap<>();
        // Pages under a path prefix, one list per cursor page
        final Map<String, List<List<String>>> pagesUnder = new LinkedHashMap<>();

        void object(String pid, String model, String pidPath) {
            SolrDocument doc = new SolrDocument();
            doc.setField("pid", pid);
            doc.setField("model", model);
            doc.setField("own_pid_path", pidPath);
            objects.put(pid, doc);
        }

        @Override
        public NamedList<Object> request(SolrRequest request, String collection) {
            requests.add(request);
            NamedList<Object> response = new NamedList<>();
            SolrParams params = request.getParams();
            SolrDocumentList results = new SolrDocumentList();
            String q = params.get("q");
            if (q.startsWith("{!terms f=pid}")) {
                for (String pid : q.substring("{!terms f=pid}".length()).split(",")) {
                    if (objects.containsKey(pid)) {
                        results.add(objects.get(pid));
                    }
                }
            } else {
                List<List<String>> cursorPages = pagesUnder.getOrDefault(params.get("path"), List.of());
                String cursor = params.get("cursorMark");
                int index = "*".equals(cursor) ? 0 : Integer.parseInt(cursor);
                if (index < cursorPages.size()) {
                    for (String pid : cursorPages.get(index)) {
                        SolrDocument doc = new SolrDocument();
                        doc.setField("pid", pid);
                        results.add(doc);
                    }
                    response.add("nextCursorMark", String.valueOf(index + 1));
                } else {
                    response.add("nextCursorMark", cursor);
                }
            }
            response.add("response", results);
            return response;
        }

        @Override
        public void close() {
        }
    }
}
