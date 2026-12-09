package cz.mzk.kramerius.plugin.alto;

import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * The ALTO version and the processing software from the ALTO {@code Description}.
 *
 * <p>Only the header is read: parsing stops at the end of {@code Description}, or at {@code Layout} when there is none,
 * so the text of the page, which is most of the file, is never read.</p>
 *
 * <p>ALTO v2 and v3 list the software under {@code OCRProcessing}, v4 under {@code Processing}. Both are covered by
 * taking every {@code processingSoftware} in the header.</p>
 *
 * @param version {@code SCHEMAVERSION} of the root, else the number from the namespace, else null
 * @param software every {@code processingSoftware}, in document order
 */
record AltoHeader(String version, List<Software> software) {

    /**
     * Each part is null when the ALTO leaves it out or empty.
     */
    record Software(String creator, String name, String version) {

        /**
         * @return the parts that are present joined with spaces, such as "ABBYY ABBYY FineReader Server 14.0"
         */
        String full() {
            return String.join(" ", Stream.of(creator, name, version).filter(part -> part != null).toList());
        }
    }

    private static final Pattern NAMESPACE_VERSION = Pattern.compile("/alto/ns-v(\\d+)#");
    private static final XMLInputFactory FACTORY = createFactory();

    private static XMLInputFactory createFactory() {
        XMLInputFactory factory = XMLInputFactory.newInstance();
        factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
        return factory;
    }

    /**
     * @throws XMLStreamException if the header is not well-formed XML or the root is not {@code alto}
     */
    static AltoHeader read(InputStream alto) throws XMLStreamException {
        XMLStreamReader reader = FACTORY.createXMLStreamReader(alto);
        try {
            return read(reader);
        } finally {
            reader.close();
        }
    }

    private static AltoHeader read(XMLStreamReader reader) throws XMLStreamException {
        String version = null;
        List<Software> software = new ArrayList<>();
        boolean root = true;
        // Set inside a processingSoftware: creator, name, version
        String[] current = null;

        while (reader.hasNext()) {
            int event = reader.next();
            if (event == XMLStreamConstants.START_ELEMENT) {
                String name = reader.getLocalName();
                if (root) {
                    if (!name.equals("alto")) {
                        throw new XMLStreamException("Root element is '" + name + "', not 'alto'");
                    }
                    version = version(reader);
                    root = false;
                } else if (name.equals("Layout")) {
                    break;
                } else if (name.equals("processingSoftware")) {
                    current = new String[3];
                } else if (current != null && name.equals("softwareCreator")) {
                    current[0] = textOrNull(reader.getElementText());
                } else if (current != null && name.equals("softwareName")) {
                    current[1] = textOrNull(reader.getElementText());
                } else if (current != null && name.equals("softwareVersion")) {
                    current[2] = textOrNull(reader.getElementText());
                }
            } else if (event == XMLStreamConstants.END_ELEMENT) {
                String name = reader.getLocalName();
                if (name.equals("processingSoftware")) {
                    software.add(new Software(current[0], current[1], current[2]));
                    current = null;
                } else if (name.equals("Description")) {
                    break;
                }
            }
        }
        if (root) {
            throw new XMLStreamException("No root element");
        }
        return new AltoHeader(version, software);
    }

    private static String version(XMLStreamReader reader) {
        String schemaVersion = reader.getAttributeValue(null, "SCHEMAVERSION");
        if (schemaVersion != null && !schemaVersion.isBlank()) {
            return schemaVersion.trim();
        }
        String namespace = reader.getNamespaceURI();
        if (namespace != null) {
            Matcher matcher = NAMESPACE_VERSION.matcher(namespace);
            if (matcher.find()) {
                return matcher.group(1);
            }
        }
        return null;
    }

    private static String textOrNull(String text) {
        String trimmed = text.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
