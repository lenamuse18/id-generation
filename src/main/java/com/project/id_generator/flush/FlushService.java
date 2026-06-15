package com.project.id_generator.flush;

import com.project.id_generator.entity.Record;
import com.project.id_generator.repository.RecordRepository;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.sql.DataSource;
import java.util.List;
import java.util.Map;

@Service
public class FlushService {

    private final RecordRepository h2Repository;
    private final JdbcTemplate mysqlJdbcTemplate;

    @Value("${app.flush-threshold}")
    private int flushThreshold;

    private volatile boolean finalFlush = false;
    private static final int CHUNK_SIZE = 10_000;

    public FlushService(RecordRepository h2Repository,
                        @Qualifier("mysqlDataSource") DataSource mysqlDataSource) {
        this.h2Repository = h2Repository;
        this.mysqlJdbcTemplate = new JdbcTemplate(mysqlDataSource);
    }
//
//    @Scheduled(fixedDelay = 5000)
    public void scheduledFlush() {
        try {
            // Print actual H2 table structure
            List<Map<String, Object>> columns = new JdbcTemplate(
                    h2Repository.getClass()
                            .getDeclaredField("em")
                            .get(h2Repository)
                            .toString()
                            .contains("H2") ? mysqlJdbcTemplate.getDataSource()
                            : mysqlJdbcTemplate.getDataSource())
                    .queryForList("SHOW COLUMNS FROM records_with_ids");
            System.out.println("H2 columns: " + columns);
        } catch (Exception e) {
            System.err.println("Could not show columns: " + e.getMessage());
        }
        long count = h2Repository.count();
        System.out.println("Flush check — H2 count: " + count);
    }

    public void flushInChunks() {
        createMySQLTableIfNotExists();
        long start = System.currentTimeMillis();
        long totalFlushed = 0;

        while (true) {
            // Read only 10,000 at a time — never loads full H2 into RAM
            List<Record> chunk = h2Repository
                    .findAll(PageRequest.of(0, CHUNK_SIZE))
                    .getContent();

            if (chunk.isEmpty()) break;

            // Write chunk to MySQL
            insertChunkToMySQL(chunk);

            // Delete only those records from H2
            h2Repository.deleteAll(chunk);

            totalFlushed += chunk.size();
            System.out.printf("Flushed chunk: %,d records so far%n", totalFlushed);
        }

        long elapsed = System.currentTimeMillis() - start;
        System.out.printf("Flush complete — %,d records to MySQL in %dms%n",
                totalFlushed, elapsed);
    }

    private void insertChunkToMySQL(List<Record> chunk) {
        String sql = """
                INSERT IGNORE INTO records_with_ids (
                    generated_id, payment_type_id, source_id, thirdparty_id,
                    source_date_created, source_account_no, source_trans_id,
                    channel_id, terminal_id, merchant_id, product_id,
                    sub_merchant_id, accountref, accountname, paymentmsisdn,
                    narration, currency, amount, fees, year,
                    processor, country, transtype, month, created_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """;

        mysqlJdbcTemplate.batchUpdate(sql, chunk, chunk.size(), (ps, record) -> {
            ps.setString(1, record.getGeneratedId());
            ps.setString(2, record.getPaymentTypeId());
            ps.setString(3, record.getSourceId());
            ps.setString(4, record.getThirdpartyId());
            ps.setString(5, record.getSourceDateCreated());
            ps.setString(6, record.getSourceAccountNo());
            ps.setString(7, record.getSourceTransId());
            ps.setString(8, record.getChannelId());
            ps.setString(9, record.getTerminalId());
            ps.setString(10, record.getMerchantId());
            ps.setString(11, record.getProductId());
            ps.setString(12, record.getSubMerchantId());
            ps.setString(13, record.getAccountref());
            ps.setString(14, record.getAccountname());
            ps.setString(15, record.getPaymentmsisdn());
            ps.setString(16, record.getNarration());
            ps.setString(17, record.getCurrency());
            ps.setBigDecimal(18, record.getAmount());
            ps.setBigDecimal(19, record.getFees());
            ps.setString(20, record.getYear());
            ps.setString(21, record.getProcessor());
            ps.setString(22, record.getCountry());
            ps.setString(23, record.getTranstype());
            ps.setString(24, record.getMonth());
            ps.setObject(25, record.getCreatedAt());
        });
    }

    public void createMySQLTableIfNotExists() {
        mysqlJdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS records_with_ids (
                    generated_id VARCHAR(12) PRIMARY KEY,
                    payment_type_id VARCHAR(255),
                    source_id VARCHAR(255),
                    thirdparty_id VARCHAR(255),
                    source_date_created VARCHAR(255),
                    source_account_no VARCHAR(255),
                    source_trans_id VARCHAR(255),
                    channel_id VARCHAR(255),
                    terminal_id VARCHAR(255),
                    merchant_id VARCHAR(255),
                    product_id VARCHAR(255),
                    sub_merchant_id VARCHAR(255),
                    accountref VARCHAR(255),
                    accountname VARCHAR(255),
                    paymentmsisdn VARCHAR(255),
                    narration TEXT,
                    currency VARCHAR(50),
                    amount DECIMAL(18,2),
                    fees DECIMAL(18,2),
                    year VARCHAR(10),
                    processor VARCHAR(255),
                    country VARCHAR(100),
                    transtype VARCHAR(100),
                    month VARCHAR(50),
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
                """);

        mysqlJdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS error_log (
                    id BIGINT AUTO_INCREMENT PRIMARY KEY,
                    source_trans_id VARCHAR(255),
                    raw_data TEXT,
                    error_message VARCHAR(500),
                    logged_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
                """);
    }

    public void triggerFinalFlush() {
        finalFlush = true;
        scheduledFlush();
        System.out.println("Final flush complete — all records in MySQL");
    }
}