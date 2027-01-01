package com.github.marschall.jfr.jdbctemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementCreator;
import org.springframework.jdbc.core.PreparedStatementSetter;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.jdbc.core.SqlProvider;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingFile;

class JfrJdbcOperationsTest {

  @RegisterExtension
  static final JfrRecordingExtension JFR_RECORDING_EXTENSION = new JfrRecordingExtension(JfrJdbcOperations.JdbcEvent.class);

  private SingleConnectionDataSource dataSource;
  private JdbcOperations jfrJdbcOperations;

  @BeforeEach
  void setUp() {
    this.dataSource = new SingleConnectionDataSource("jdbc:h2:mem:", true);
    this.jfrJdbcOperations = new JfrJdbcOperations(new JdbcTemplate(this.dataSource));

  }

  @AfterEach
  void tearDown() {
    this.dataSource.destroy();
  }

  @RepeatedTest(10)
  void simpleQuery() {
    assertEquals(Integer.valueOf(1), this.jfrJdbcOperations.queryForObject("SELECT 1 FROM dual", Integer.class));
  }

  @Test
  void multipleQueries() {
    this.jfrJdbcOperations.execute("CREATE TABLE t1 (c1 int, c2 int)");
    this.jfrJdbcOperations.batchUpdate("INSERT INTO t1(c1, c2) values (?, ?)", List.of(
        new Object[] {1, 2},
        new Object[] {10, 20},
        new Object[] {100, 200},
        new Object[] {1000, 2000}
        ));
    List<Integer> values = this.jfrJdbcOperations.queryForList("SELECT c1 "
        + " FROM t1 "
        + " WHERE c2 < ?"
        + " ORDER bY c1", Integer.class, 100);
    assertEquals(List.of(1, 10), values);
  }

  @Test
  void customResultSetExtractor() {
    int[] array = this.jfrJdbcOperations.query("SELECT X FROM SYSTEM_RANGE(1, 10)", new IntArrayExtractor());
    assertEquals(10, array.length);
  }

  @Test
  void rowCallbackHandler() {
    AtomicInteger count = new AtomicInteger();
    this.jfrJdbcOperations.query("SELECT X FROM SYSTEM_RANGE(1, 12)", (RowCallbackHandler) rs -> count.incrementAndGet());
    assertEquals(12, count.get());
  }

  @Test
  void queryForStream(@TempDir Path tempDir) throws IOException {
    List<RecordedEvent> events = this.recordJdbcEvents(tempDir, () -> {
      int[] array;
      try (Stream<Integer> stream = this.jfrJdbcOperations.queryForStream("SELECT X FROM SYSTEM_RANGE(1, 10)", (rs, i) -> rs.getInt(1))) {
        array = stream.mapToInt(Integer::intValue).toArray();
      }
      assertEquals(10, array.length);
    });
    assertEquals(1, events.size());
    assertEquals(10L, events.get(0).getLong("rowCount"));
  }

  @Test
  void queryForStreamOverloads(@TempDir Path tempDir) throws IOException {
    List<RecordedEvent> events = this.recordJdbcEvents(tempDir, () -> {
      PreparedStatementCreator psc = new SqlPreparedStatementCreator("SELECT X FROM SYSTEM_RANGE(1, 4)");
      try (Stream<Integer> stream = this.jfrJdbcOperations.queryForStream(psc, (rs, i) -> rs.getInt(1))) {
        assertEquals(4L, stream.count());
      }
      PreparedStatementSetter pss = ps -> ps.setInt(1, 5);
      try (Stream<Integer> stream = this.jfrJdbcOperations.queryForStream("SELECT X FROM SYSTEM_RANGE(1, ?)", pss, (rs, i) -> rs.getInt(1))) {
        assertEquals(5L, stream.count());
      }
      try (Stream<Integer> stream = this.jfrJdbcOperations.queryForStream("SELECT X FROM SYSTEM_RANGE(1, ?)", (rs, i) -> rs.getInt(1), 6)) {
        assertEquals(6L, stream.count());
      }
      try (Stream<Integer> stream = this.jfrJdbcOperations.queryForStream("SELECT X FROM SYSTEM_RANGE(1, 10)", (rs, i) -> rs.getInt(1))) {
        assertEquals(3L, stream.limit(3).count());
      }
      try (Stream<Integer> stream = this.jfrJdbcOperations.queryForStream("SELECT X FROM SYSTEM_RANGE(1, 0)", (rs, i) -> rs.getInt(1))) {
        assertEquals(0L, stream.count());
      }
    });
    assertEquals(5, events.size());
    assertEquals(List.of(4L, 5L, 6L, 3L, 0L), events.stream().map(e -> e.getLong("rowCount")).toList());
  }

  private List<RecordedEvent> recordJdbcEvents(Path tempDir, Runnable action) throws IOException {
    Path recordingPath = tempDir.resolve("recording.jfr");
    try (Recording recording = new Recording()) {
      recording.enable(JfrJdbcOperations.JdbcEvent.class);
      recording.setToDisk(true);
      recording.setDestination(recordingPath);
      recording.start();
      action.run();
      recording.stop();
    }
    List<RecordedEvent> events = new ArrayList<>();
    String eventName = JfrJdbcOperations.JdbcEvent.class.getName();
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

  static final class IntArrayExtractor implements ResultSetExtractor<int[]> {

    @Override
    public int[] extractData(ResultSet rs) throws SQLException, DataAccessException {
      List<Integer> list = new ArrayList<>();
      while (rs.next()) {
        list.add(rs.getInt(1));
      }
      return list.stream().mapToInt(Integer::intValue).toArray();
    }

  }

  static final class SqlPreparedStatementCreator implements PreparedStatementCreator, SqlProvider {

    private final String sql;

    SqlPreparedStatementCreator(String sql) {
      this.sql = sql;
    }

    @Override
    public PreparedStatement createPreparedStatement(Connection con) throws SQLException {
      return con.prepareStatement(this.sql);
    }

    @Override
    public String getSql() {
      return this.sql;
    }

  }

}
