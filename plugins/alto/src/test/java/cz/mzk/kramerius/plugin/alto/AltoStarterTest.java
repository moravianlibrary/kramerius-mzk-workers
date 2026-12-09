package cz.mzk.kramerius.plugin.alto;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class AltoStarterTest {

    @Test
    void parsesScan() {
        assertFalse(AltoStarter.parseScan(null));
        assertFalse(AltoStarter.parseScan("objects"));
        assertTrue(AltoStarter.parseScan(" datastreams "));
        assertThrows(IllegalArgumentException.class, () -> AltoStarter.parseScan("blobs"));
    }
}
