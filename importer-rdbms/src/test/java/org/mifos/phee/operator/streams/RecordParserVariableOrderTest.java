package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.jayway.jsonpath.DocumentContext;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.mifos.phee.operator.entity.variable.Variable;
import org.mifos.phee.operator.entity.variable.VariableRepository;
import org.mifos.phee.operator.importer.JsonPathReader;

/**
 * PHEE-525: variables are upserted by (instance, name), and a duplicate or out-of-order record (a broker
 * restart re-exports from the last acknowledged position) overwrote a newer value, and the transfer fields copied
 * from it. A record older than the stored value is skipped.
 */
class RecordParserVariableOrderTest {

    private static final long INSTANCE = 42L;

    /** A variable repository holding the given {name -> timestamp}. */
    static VariableRepository storedVariables(Map<String, Long> stored) {
        return (VariableRepository) Proxy.newProxyInstance(VariableRepository.class.getClassLoader(), new Class<?>[] {VariableRepository.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "findFirstByWorkflowInstanceKeyAndNameOrderByTimestampDesc" -> Optional.ofNullable(stored.get((String) args[1]))
                            .map(ts -> new Variable().withWorkflowInstanceKey((Long) args[0]).withName((String) args[1]).withTimestamp(ts)
                                    .withPosition(stored.get(args[1] + "@position")));
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "VariableRepository fake";
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    private static DocumentContext record(String name, long timestamp) {
        return JsonPathReader.parse("""
                {"recordType":"EVENT","intent":"UPDATED","valueType":"VARIABLE","timestamp":%d,
                 "value":{"processInstanceKey":%d,"name":"%s","value":"\\"B\\""}}
                """.formatted(timestamp, INSTANCE, name));
    }

    @Test
    void aRecordOlderThanTheStoredValueIsSkipped() throws Exception {
        RecordParser parser = new RecordParser();
        parser.variableRepository = storedVariables(Map.of("errorInformation", 2000L));

        // nothing else is set up: had it gone on to the transformers, it would have thrown
        List<Object> saved = parser.processVariable(record("errorInformation", 1000L), "PayerFundTransfer", INSTANCE, 1L, 1000L, "TRANSFER",
                record("errorInformation", 1000L));

        assertTrue(saved.isEmpty());
    }

    @Test
    void aNewerOrSameTimeRecordIsNotOlder() {
        RecordParser parser = new RecordParser();
        parser.variableRepository = storedVariables(Map.of("errorInformation", 2000L));

        assertEquals(false, parser.isOlderThanStored(INSTANCE, "errorInformation", 2000L));
        assertEquals(false, parser.isOlderThanStored(INSTANCE, "errorInformation", 3000L));
        assertEquals(false, parser.isOlderThanStored(INSTANCE, "notStoredYet", 1L));
        assertEquals(true, parser.isOlderThanStored(INSTANCE, "errorInformation", 1999L));
    }

    @Test
    void positionsDecideWhenBothHaveOne_aClockThatWentBackDoesNotMatter() {
        RecordParser parser = new RecordParser();
        // stored: timestamp 2000 at position 50
        parser.variableRepository = storedVariables(Map.of("errorInformation", 2000L, "errorInformation@position", 50L));

        // a later record (position 51) whose timestamp went back to 1500 is newer
        assertEquals(false, parser.isOlderThanStored(INSTANCE, "errorInformation", 1500L, 51L));
        // an earlier record (position 49) with a later timestamp is older
        assertEquals(true, parser.isOlderThanStored(INSTANCE, "errorInformation", 2500L, 49L));
        // the same record again isn't older
        assertEquals(false, parser.isOlderThanStored(INSTANCE, "errorInformation", 2000L, 50L));
    }

    @Test
    void aRowStoredBeforeThePositionColumnFallsBackToTheTimestamp() {
        RecordParser parser = new RecordParser();
        parser.variableRepository = storedVariables(Map.of("errorInformation", 2000L));

        assertEquals(true, parser.isOlderThanStored(INSTANCE, "errorInformation", 1999L, 51L));
        assertEquals(false, parser.isOlderThanStored(INSTANCE, "errorInformation", 2001L, 51L));
    }

    @Test
    void theRecordsPositionIsRead() {
        assertEquals(77L, RecordParser.recordPosition(JsonPathReader.parse("{\"position\":77}")));
        assertEquals(null, RecordParser.recordPosition(JsonPathReader.parse("{\"timestamp\":1}")));
    }
}
