package cz.mzk.kramerius.plugin.taasocr;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Rewrites image URLs before they are downloaded, for example to reach the image server through a proxy inside the
 * cluster. The same rewrite the is-host-rewrite-agent applies inside Kramerius, which does not reach process JVMs.
 */
final class ImageUrlRewrite {

    private record Rule(Pattern pattern, String replacement) {
    }

    private final List<Rule> rules;

    private ImageUrlRewrite(List<Rule> rules) {
        this.rules = rules;
    }

    /**
     * @param config {@code ;}-separated {@code regex=>replacement} rules, null or blank for none
     */
    static ImageUrlRewrite parse(String config) {
        List<Rule> rules = new ArrayList<>();
        if (config != null) {
            for (String rule : config.split(";")) {
                if (rule.isBlank()) {
                    continue;
                }
                int arrow = rule.indexOf("=>");
                if (arrow <= 0) {
                    throw new IllegalArgumentException("Image URL rewrite rule is not 'regex=>replacement': '" + rule + "'");
                }
                try {
                    rules.add(new Rule(Pattern.compile(rule.substring(0, arrow).trim()), rule.substring(arrow + 2).trim()));
                } catch (PatternSyntaxException e) {
                    throw new IllegalArgumentException("Image URL rewrite rule has an invalid regex: '" + rule + "'", e);
                }
            }
        }
        return new ImageUrlRewrite(List.copyOf(rules));
    }

    /**
     * @return the URL with the first matching rule applied to its first match, or unchanged
     */
    String apply(String url) {
        for (Rule rule : rules) {
            var matcher = rule.pattern().matcher(url);
            if (matcher.find()) {
                return matcher.replaceFirst(rule.replacement());
            }
        }
        return url;
    }
}
