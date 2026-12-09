package cz.mzk.kramerius.plugin.taasocr;

import cz.osdd.taas.client.DomainInfo;
import cz.osdd.taas.client.SubmitOptions;
import cz.osdd.taas.client.TaasClient;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * taas over its WebSocket: each page is submitted on its own, labelled with its PID, and its result is pushed back.
 */
final class TaasOcr implements OcrRun.Ocr {

    static final List<String> OUTPUTS = List.of("alto", "txt");

    private final String url;
    private final String apiKey;
    private final SubmitOptions options;

    /**
     * @param engineOptions validated by taas against the domain's schema, null for none
     */
    TaasOcr(String url, String apiKey, String domain, Map<String, Object> engineOptions) {
        this.url = url;
        this.apiKey = apiKey;
        this.options = SubmitOptions.defaults()
                .withDomain(domain)
                .withOutputs(OUTPUTS.toArray(String[]::new))
                .withOptions(engineOptions);
    }

    @Override
    public OcrRun.Connection open(OcrRun.Listener listener) {
        TaasClient client = new TaasClient(url, apiKey,
                result -> listener.done(result.externalId(), result.alto(), result.txt()),
                event -> listener.failed(event.externalId(), event.error()),
                options);
        try {
            requireDomain(client.domains(), options.domain());
            client.start();
        } catch (RuntimeException e) {
            client.close();
            throw e;
        }
        return new OcrRun.Connection() {
            @Override
            public void submit(Path image, String pid) throws IOException {
                try {
                    client.submit(image, pid, options);
                } catch (UncheckedIOException e) {
                    throw e.getCause();
                }
            }

            @Override
            public void close() {
                client.close();
            }
        };
    }

    /**
     * Fails the run before any page instead of on every page.
     */
    static void requireDomain(List<DomainInfo> domains, String domain) {
        DomainInfo info = domains.stream().filter(d -> d.name().equals(domain)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("taas has no domain '" + domain + "' for this API key, it has: "
                        + String.join(", ", domains.stream().map(DomainInfo::name).toList())));
        if (!info.outputs().containsAll(OUTPUTS)) {
            throw new IllegalArgumentException("taas domain '" + domain + "' gives " + info.outputs() + ", not " + OUTPUTS);
        }
    }
}
