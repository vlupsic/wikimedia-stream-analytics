package org.example.wiki;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecentChangeParserTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void computesByteDeltaAndFlattens() throws Exception {
        String raw = "{\"id\":42,\"type\":\"edit\",\"namespace\":0,\"title\":\"Hello, World\","
                + "\"comment\":\"typo\",\"user\":\"Alice\",\"bot\":false,\"minor\":true,"
                + "\"server_name\":\"en.wikipedia.org\",\"wiki\":\"enwiki\","
                + "\"length\":{\"old\":100,\"new\":140},\"revision\":{\"old\":1,\"new\":2},"
                + "\"timestamp\":1718900000}";

        EditRow row = RecentChangeParser.parse(mapper.readTree(raw));

        assertEquals(40, row.byteDelta());
        assertEquals("enwiki", row.wiki());
        assertEquals(4, row.commentLength());
        assertTrue(row.toCsv().contains("\"Hello, World\""));
    }

    @Test
    void toleratesMissingLengthObject() throws Exception {
        String raw = "{\"id\":7,\"type\":\"log\",\"namespace\":1,\"title\":\"X\","
                + "\"user\":\"Bob\",\"bot\":true,\"server_name\":\"de.wikipedia.org\","
                + "\"wiki\":\"dewiki\",\"timestamp\":1718900001}";

        EditRow row = RecentChangeParser.parse(mapper.readTree(raw));

        assertEquals(0, row.byteDelta());
        assertTrue(row.bot());
    }

    @Test
    void escapesQuotesInsideTitle() throws Exception {
        String raw = "{\"id\":9,\"type\":\"edit\",\"namespace\":6,"
                + "\"title\":\"File:A \\\"quoted\\\" name.jpg\",\"comment\":\"\","
                + "\"user\":\"Cvetko\",\"wiki\":\"commonswiki\",\"timestamp\":1718900002}";

        EditRow row = RecentChangeParser.parse(mapper.readTree(raw));

        assertTrue(row.toCsv().contains("\"File:A \"\"quoted\"\" name.jpg\""));
    }
}
