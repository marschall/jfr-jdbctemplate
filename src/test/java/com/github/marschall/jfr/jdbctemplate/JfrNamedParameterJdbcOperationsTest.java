package com.github.marschall.jfr.jdbctemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcOperations;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingFile;

class JfrNamedParameterJdbcOperationsTest {

  @RegisterExtension
  static final JfrRecordingExtension JFR_RECORDING_EXTENSION = new JfrRecordingExtension(JfrNamedParameterJdbcOperations.JdbcNamedEvent.class);


  private SingleConnectionDataSource dataSource;
  private NamedParameterJdbcOperations jfrNamedJdbcOperations;

  @BeforeEach
  void setUp() {
    this.dataSource = new SingleConnectionDataSource("jdbc:h2:mem:", true);
    JfrJdbcOperations jfrdbcOperations = new JfrJdbcOperations(new JdbcTemplate(this.dataSource));
    this.jfrNamedJdbcOperations = new JfrNamedParameterJdbcOperations(new NamedParameterJdbcTemplate(jfrdbcOperations));
  }

  @AfterEach
  void tearDown() {
    this.dataSource.destroy();
  }

  @Test
  void simpleQuery() {
    assertEquals(Integer.valueOf(1), this.jfrNamedJdbcOperations.queryForObject(
            "SELECT 1 FROM dual WHERE 1 < :arg", Map.of("arg", 2),
            Integer.class));
  }

  @Test
  void multipleQueries() {
    this.jfrNamedJdbcOperations.getJdbcOperations().execute("CREATE TABLE t1 (c1 int, c2 int)");
    this.jfrNamedJdbcOperations.batchUpdate("INSERT INTO t1(c1, c2) values (:c1, :c2)", new Map[] {
        Map.of("c1", 1, "c2", 2),
        Map.of("c1", 10, "c2", 20),
        Map.of("c1", 100, "c2", 200),
        Map.of("c1", 1000, "c2", 2000)
    });
    List<Integer> values = this.jfrNamedJdbcOperations.queryForList("SELECT c1 "
        + " FROM t1 "
        + " WHERE c2 < :limit"
        + " ORDER bY c1", Map.of("limit", 100), Integer.class);
    assertEquals(List.of(1, 10), values);
  }

  @Test
  void queryForStream(@TempDir Path tempDir) throws IOException {
    List<RecordedEvent> events = this.recordNamedEvents(tempDir, () -> {
      int[] array;
      try (Stream<Integer> stream = this.jfrNamedJdbcOperations.queryForStream("SELECT x FROM SYSTEM_RANGE(1, 10) WHERE x < :limit", Map.of("limit", 10), (rs, i) -> rs.getInt(1))) {
        array = stream.mapToInt(Integer::intValue).toArray();
      }
      assertEquals(9, array.length);
      try (Stream<Integer> stream = this.jfrNamedJdbcOperations.queryForStream("SELECT x FROM SYSTEM_RANGE(1, 10) WHERE x <= :limit", new MapSqlParameterSource("limit", 4), (rs, i) -> rs.getInt(1))) {
        assertEquals(4L, stream.count());
      }
      try (Stream<Integer> stream = this.jfrNamedJdbcOperations.queryForStream("SELECT x FROM SYSTEM_RANGE(1, 10) WHERE x < :limit", new MapSqlParameterSource("limit", 0), (rs, i) -> rs.getInt(1))) {
        assertEquals(0L, stream.count());
      }
    });
    assertEquals(3, events.size());
    assertEquals(List.of(9L, 4L, 0L), events.stream().map(e -> e.getLong("rowCount")).toList());
  }

  private List<RecordedEvent> recordNamedEvents(Path tempDir, Runnable action) throws IOException {
    Path recordingPath = tempDir.resolve("recording.jfr");
    try (Recording recording = new Recording()) {
      recording.enable(JfrNamedParameterJdbcOperations.JdbcNamedEvent.class);
      recording.setToDisk(true);
      recording.setDestination(recordingPath);
      recording.start();
      action.run();
      recording.stop();
    }
    List<RecordedEvent> events = new ArrayList<>();
    String eventName = JfrNamedParameterJdbcOperations.JdbcNamedEvent.class.getName();
    try (RecordingFile recordingFile = new RecordingFile(recordingPath)) {
      while (recordingFile.hasMoreEvents()) {
        RecordedEvent event = recordingFile.readEvent();
        if (event.getEventType().getName().equals(eventName)) {
          events.add(event);
        }
      }
    }
    return events;
  }

}
