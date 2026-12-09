package cz.mzk.kramerius.plugin.alto;

import org.junit.jupiter.api.Test;

import javax.xml.stream.XMLStreamException;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class AltoHeaderTest {

    static final String ALTO_V2 = """
            <?xml version="1.0" encoding="UTF-8"?>
            <alto xmlns="http://www.loc.gov/standards/alto/ns-v2#">
              <Description>
                <MeasurementUnit>pixel</MeasurementUnit>
                <OCRProcessing ID="OCR_0">
                  <ocrProcessingStep>
                    <processingSoftware>
                      <softwareCreator>ABBYY</softwareCreator>
                      <softwareName>ABBYY FineReader Engine</softwareName>
                      <softwareVersion>11</softwareVersion>
                    </processingSoftware>
                  </ocrProcessingStep>
                </OCRProcessing>
              </Description>
              <Layout><Page ID="P1"/></Layout>
            </alto>
            """;

    static final String ALTO_V4 = """
            <alto xmlns="http://www.loc.gov/standards/alto/ns-v4#" SCHEMAVERSION="4.2">
              <Description>
                <Processing ID="IdOcr">
                  <processingSoftware>
                    <softwareCreator>ABBYY</softwareCreator>
                    <softwareName>ABBYY FineReader Server</softwareName>
                    <softwareVersion>14.0</softwareVersion>
                  </processingSoftware>
                </Processing>
                <Processing ID="IdPost">
                  <processingSoftware><softwareName>PERO</softwareName></processingSoftware>
                </Processing>
              </Description>
            </alto>
            """;

    private static AltoHeader read(String alto) throws XMLStreamException {
        return AltoHeader.read(new ByteArrayInputStream(alto.strip().getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void readsSoftwareFromOcrProcessing() throws Exception {
        AltoHeader header = read(ALTO_V2);

        assertEquals("2", header.version());
        assertEquals(List.of(new AltoHeader.Software("ABBYY", "ABBYY FineReader Engine", "11")), header.software());
    }

    @Test
    void readsEverySoftwareFromProcessingAndPrefersSchemaVersion() throws Exception {
        AltoHeader header = read(ALTO_V4);

        assertEquals("4.2", header.version());
        assertEquals(List.of(new AltoHeader.Software("ABBYY", "ABBYY FineReader Server", "14.0"),
                new AltoHeader.Software(null, "PERO", null)), header.software());
        assertEquals("ABBYY ABBYY FineReader Server 14.0", header.software().get(0).full());
        assertEquals("PERO", header.software().get(1).full());
    }

    @Test
    void stopsAtTheEndOfTheHeader() throws Exception {
        // The page after the header is broken, which only a full parse would notice
        AltoHeader header = read("<alto><Description><processingSoftware><softwareName>X</softwareName>"
                + "</processingSoftware></Description><Layout><broken></alto>");

        assertNull(header.version());
        assertEquals(List.of(new AltoHeader.Software(null, "X", null)), header.software());
    }

    @Test
    void altoWithoutDescriptionHasNoSoftware() throws Exception {
        AltoHeader header = read("<alto xmlns=\"http://www.loc.gov/standards/alto/ns-v3#\"><Layout/></alto>");

        assertEquals("3", header.version());
        assertEquals(List.of(), header.software());
    }

    @Test
    void rejectsWhatIsNotAlto() {
        assertThrows(XMLStreamException.class, () -> read("<html/>"));
        assertThrows(XMLStreamException.class, () -> read("not xml"));
        assertThrows(XMLStreamException.class, () -> read(""));
    }
}
