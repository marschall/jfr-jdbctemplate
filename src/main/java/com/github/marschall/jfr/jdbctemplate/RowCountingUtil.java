package com.github.marschall.jfr.jdbctemplate;

import java.lang.reflect.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collection;
import java.util.Map;

import org.springframework.jdbc.core.RowMapper;

final class RowCountingUtil {

  private RowCountingUtil() {
    throw new AssertionError("not instantiable");
  }

  static int getSize(Object o) {
    if (o == null) {
      return -1;
    }
    if (o instanceof Collection) {
      return ((Collection<?>) o).size();
    }
    if (o instanceof Map) {
      return ((Map<?, ?>) o).size();
    }
    if (o.getClass().isArray()) {
      return Array.getLength(o);
    }
    return -1;
  }

  static long countRows(int[] updateCount) {
    long count = 0L;
    for (int i : updateCount) {
      if (i == Statement.SUCCESS_NO_INFO) {
        return Statement.SUCCESS_NO_INFO;
      }
      count += i;
    }
    return count;
  }

  static long countRows(int[][] updateCounts) {
    long count = 0L;
    for (int[] updateCount : updateCounts) {
      long i = RowCountingUtil.countRows(updateCount);
      if (i == Statement.SUCCESS_NO_INFO) {
        return Statement.SUCCESS_NO_INFO;
      }
      count += i;
    }
    return count;
  }

  static final class CountingRowMapper<T> implements RowMapper<T> {

    private long count;

    private final RowMapper<T> delegate;

    CountingRowMapper(RowMapper<T> delegate) {
      this.delegate = delegate;
      this.count = 0L;
    }

    @Override
    public T mapRow(ResultSet rs, int rowNum) throws SQLException {
      T result = this.delegate.mapRow(rs, rowNum);
      this.count += 1L;
      return result;
    }

    long getRowCount() {
      return this.count;
    }

  }

}
