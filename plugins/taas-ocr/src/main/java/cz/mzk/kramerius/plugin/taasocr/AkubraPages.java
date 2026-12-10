package cz.mzk.kramerius.plugin.taasocr;

import com.google.inject.Guice;
import cz.incad.kramerius.fedora.RepoModule;
import org.ceskaexpedice.akubra.AkubraRepository;
import org.ceskaexpedice.akubra.DatastreamMetadata;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.Map;

/**
 * Reads page images and writes OCR results through the Kramerius Akubra repository, which takes the same lock as
 * Kramerius itself, so a write cannot interleave with an edit made elsewhere.
 */
final class AkubraPages implements OcrRun.Images, OcrRun.Store, AutoCloseable {

    static final String IMAGE_DATASTREAM = "IMG_FULL";
    static final String ALTO_DATASTREAM = "ALTO";
    static final String TEXT_DATASTREAM = "TEXT_OCR";
    // As AltoEditor writes them
    static final String ALTO_MIMETYPE = "application/xml";
    static final String TEXT_MIMETYPE = "text/plain";

    // What taas accepts
    private static final Map<String, String> EXTENSIONS = Map.of(
            "image/jpeg", ".jpg", "image/jpg", ".jpg", "image/png", ".png", "image/tiff", ".tif");

    private final AkubraRepository repository = Guice.createInjector(new RepoModule()).getInstance(AkubraRepository.class);
    private final ImageUrlRewrite urlRewrite;
    private volatile boolean lockReady;
    private final HttpClient http = HttpClient.newBuilder()
            .followRedirects(HttpClient.Redirect.NORMAL)
            .connectTimeout(Duration.ofSeconds(30))
            .build();

    AkubraPages(ImageUrlRewrite urlRewrite) {
        this.urlRewrite = urlRewrite;
    }

    @Override
    public Path fetch(String pid, Path dir) throws IOException {
        DatastreamMetadata metadata = repository.getDatastreamMetadata(pid, IMAGE_DATASTREAM);
        if (metadata == null) {
            throw new IOException("no " + IMAGE_DATASTREAM);
        }
        String name = pid.replace(':', '_');
        if ("M".equals(metadata.getControlGroup())) {
            Path file = dir.resolve(name + extension(metadata.getMimetype()));
            try (InputStream content = repository.getDatastreamContent(pid, IMAGE_DATASTREAM).asInputStream()) {
                Files.copy(content, file, StandardCopyOption.REPLACE_EXISTING);
            }
            return file;
        }

        String location = metadata.getLocation();
        if (location == null || location.isEmpty()) {
            throw new IOException(IMAGE_DATASTREAM + " has no location");
        }
        if (location.startsWith("file:")) {
            Path file = dir.resolve(name + extension(metadata.getMimetype()));
            Files.copy(Path.of(URI.create(location)), file, StandardCopyOption.REPLACE_EXISTING);
            return file;
        }
        return download(urlRewrite.apply(location), dir, name, metadata.getMimetype());
    }

    private Path download(String url, Path dir, String name, String mimetype) throws IOException {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofMinutes(2)).GET().build();
        Path partial = dir.resolve(name + ".part");
        HttpResponse<Path> response;
        try {
            response = http.send(request, HttpResponse.BodyHandlers.ofFile(partial));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while downloading " + url, e);
        }
        if (response.statusCode() != 200) {
            Files.deleteIfExists(partial);
            throw new IOException("HTTP " + response.statusCode() + " from " + url);
        }
        String contentType = response.headers().firstValue("Content-Type").orElse(mimetype);
        Path file;
        try {
            file = dir.resolve(name + extension(contentType));
        } catch (IOException e) {
            Files.deleteIfExists(partial);
            throw e;
        }
        return Files.move(partial, file, StandardCopyOption.REPLACE_EXISTING);
    }

    static String extension(String mimetype) throws IOException {
        String type = mimetype == null ? "" : mimetype.split(";")[0].trim().toLowerCase();
        String extension = EXTENSIONS.get(type);
        if (extension == null) {
            throw new IOException("image type '" + mimetype + "' is not JPEG, PNG or TIFF");
        }
        return extension;
    }

    /**
     * Replaces every version of both datastreams, wherever they were stored, with one managed version.
     */
    @Override
    public void write(String pid, byte[] alto, byte[] txt) {
        if (!lockReady) {
            // Akubra publishes its Hazelcast client before connecting it, so a second thread that takes its first lock
            // meanwhile gets a NullPointerException. The first write goes alone, the rest wait until it is through.
            synchronized (this) {
                if (!lockReady) {
                    try {
                        replace(pid, alto, txt);
                    } finally {
                        lockReady = true;
                    }
                    return;
                }
            }
        }
        replace(pid, alto, txt);
    }

    private void replace(String pid, byte[] alto, byte[] txt) {
        repository.updateManagedDatastream(pid, ALTO_DATASTREAM, ALTO_MIMETYPE, new ByteArrayInputStream(alto));
        repository.updateManagedDatastream(pid, TEXT_DATASTREAM, TEXT_MIMETYPE, new ByteArrayInputStream(txt));
    }

    @Override
    public void close() {
        repository.shutdown();
    }
}
