package cz.mzk.kramerius.plugin.taasocr;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ImageUrlRewriteTest {

    private static final String BIG_JPG = "imageserver.mzk.cz/NDK/2019/05/uc_0041/big.jpg";

    @Test
    void rewritesTheImageServerToTheProxyInsideTheCluster() {
        ImageUrlRewrite rewrite = ImageUrlRewrite.parse(
                "https?://imageserver\\.mzk\\.cz/=>http://imageserver-proxy.k7-imageserver.svc.cluster.local:80/");

        assertEquals("http://imageserver-proxy.k7-imageserver.svc.cluster.local:80/NDK/2019/05/uc_0041/big.jpg",
                rewrite.apply("http://" + BIG_JPG));
        assertEquals("http://imageserver-proxy.k7-imageserver.svc.cluster.local:80/NDK/2019/05/uc_0041/big.jpg",
                rewrite.apply("https://" + BIG_JPG));
        assertEquals("http://other.example.org/big.jpg", rewrite.apply("http://other.example.org/big.jpg"));
    }

    @Test
    void appliesTheFirstMatchingRule() {
        ImageUrlRewrite rewrite = ImageUrlRewrite.parse(" ^http://a/=>http://x/ ; ^http://=>https:// ;");

        assertEquals("http://x/big.jpg", rewrite.apply("http://a/big.jpg"));
        assertEquals("https://b/big.jpg", rewrite.apply("http://b/big.jpg"));
    }

    @Test
    void withoutRulesNothingChanges() {
        assertEquals("http://" + BIG_JPG, ImageUrlRewrite.parse(null).apply("http://" + BIG_JPG));
        assertEquals("http://" + BIG_JPG, ImageUrlRewrite.parse(" ").apply("http://" + BIG_JPG));
    }

    @Test
    void rejectsBrokenRules() {
        assertThrows(IllegalArgumentException.class, () -> ImageUrlRewrite.parse("no arrow"));
        assertThrows(IllegalArgumentException.class, () -> ImageUrlRewrite.parse("=>http://x/"));
        assertThrows(IllegalArgumentException.class, () -> ImageUrlRewrite.parse("(unclosed=>x"));
    }
}
