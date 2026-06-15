package com.project.id_generator.consumer;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

@Component
public class BatchConsumer {

    private final JdbcTemplate mysqlJdbcTemplate;
    private final ObjectMapper objectMapper;

    public static final AtomicLong totalInserted = new AtomicLong(0);
    public static final long TOTAL_RECORDS = 5_752_677;
    private static final AtomicLong startTime = new AtomicLong(0);

    public static long getTotalInserted() {
        return totalInserted.get();
    }

    public BatchConsumer(
            @Qualifier("mysqlDataSource") DataSource mysqlDataSource,
            ObjectMapper objectMapper) {
        this.mysqlJdbcTemplate = new JdbcTemplate(mysqlDataSource);
        this.objectMapper = objectMapper;
    }

    @RabbitListener(queues = "${app.queue-name}",
            containerFactory = "rabbitListenerContainerFactory")
    public void consumeBatch(String message) {
        startTime.compareAndSet(0, System.currentTimeMillis());

        List<Object[]> rows = new ArrayList<>();
        List<Object[]> errorRows = new ArrayList<>();

        try {
            List<Map<String, String>> batch = objectMapper.readValue(
                    message, new TypeReference<>() {});

            for (Map<String, String> record : batch) {
                try {
                    rows.add(mapToRow(record));
                } catch (Exception e) {
                    errorRows.add(new Object[]{
                            record.getOrDefault("source_trans_id", "unknown"),
                            record.toString(),
                            e.getMessage()
                    });
                }
            }

        } catch (Exception e) {
            System.err.println("Error parsing message: " + e.getMessage());
            return;
        }

        // Insert records to MySQL
        if (!rows.isEmpty()) {
            insertToMySQL(rows, errorRows);
        }

        // Log errors to MySQL
        if (!errorRows.isEmpty()) {
            try {
                String errorSql = "INSERT INTO error_log " +
                        "(source_trans_id, raw_data, error_message) VALUES (?,?,?)";
                mysqlJdbcTemplate.batchUpdate(errorSql, errorRows);
            } catch (Exception e) {
                System.err.println("Error logging failed: " + e.getMessage());
            }
        }

        long inserted = totalInserted.addAndGet(rows.size());
        printProgress(inserted);
    }

    private void insertToMySQL(List<Object[]> rows, List<Object[]> errorRows) {
        String sql = "INSERT IGNORE INTO records_with_ids (" +
                "generated_id, payment_type_id, source_id, thirdparty_id, " +
                "source_date_created, source_account_no, source_trans_id, " +
                "channel_id, terminal_id, merchant_id, product_id, " +
                "sub_merchant_id, accountref, accountname, paymentmsisdn, " +
                "narration, currency, amount, fees, record_year, " +
                "processor, country, transtype, record_month, created_at" +
                ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";

        try {
            mysqlJdbcTemplate.batchUpdate(sql, rows);
        } catch (Exception e) {
            System.err.println("MySQL batch insert failed: " + e.getMessage());
            int inserted = 0;
            for (Object[] row : rows) {
                try {
                    row[0] = generateId();
                    mysqlJdbcTemplate.update(sql, row);
                    inserted++;
                } catch (Exception ex) {
                    errorRows.add(new Object[]{
                            String.valueOf(row[6]),
                            java.util.Arrays.toString(row),
                            ex.getMessage()
                    });
                }
            }
            System.out.println("Retry inserted " + inserted + " records");
        }
    }

    private Object[] mapToRow(Map<String, String> record) {
        return new Object[]{
                generateId(),
                clean(record.get("payment_type_id")),
                clean(record.get("source_id")),
                clean(record.get("thirdparty_id")),
                clean(record.get("source_date_created")),
                clean(record.get("source_account_no")),
                clean(record.get("source_trans_id")),
                clean(record.get("channel_id")),
                clean(record.get("terminal_id")),
                clean(record.get("merchant_id")),
                clean(record.get("product_id")),
                clean(record.get("sub_merchant_id")),
                clean(record.get("accountref")),
                clean(record.get("accountname")),
                clean(record.get("paymentmsisdn")),
                clean(record.get("narration")),
                clean(record.get("currency")),
                parseBigDecimal(record.get("amount")),
                parseBigDecimal(record.get("fees")),
                clean(record.get("year")),
                clean(record.get("processor")),
                clean(record.get("country")),
                clean(record.get("transtype")),
                clean(record.get("month")),
                LocalDateTime.now()
        };
    }

    private String generateId() {
        return String.valueOf(ThreadLocalRandom.current()
                .nextLong(100_000_000_000L, 1_000_000_000_000L));
    }

    private String clean(String value) {
        if (value == null) return null;
        String trimmed = value.trim();
        if (trimmed.isEmpty() || trimmed.equalsIgnoreCase("nan")) return null;
        return trimmed;
    }

    private BigDecimal parseBigDecimal(String value) {
        try {
            String cleaned = clean(value);
            return cleaned == null ? null : new BigDecimal(cleaned);
        } catch (Exception e) {
            return null;
        }
    }

    private void printProgress(long inserted) {
        long elapsed = System.currentTimeMillis() - startTime.get();
        long rate = elapsed > 0 ? (inserted / (elapsed / 1000 + 1)) : 0;
        double percent = (inserted * 100.0) / TOTAL_RECORDS;
        System.out.printf("Inserted %,d / %,d (%.1f%%) — %,d records/sec — elapsed: %ds%n",
                inserted, TOTAL_RECORDS, percent, rate, elapsed / 1000);
    }
}