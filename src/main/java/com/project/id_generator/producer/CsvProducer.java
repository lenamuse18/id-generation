package com.project.id_generator.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.FileReader;
import java.io.Reader;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Component
public class CsvProducer {

    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;

    @Value("${app.csv-file-path}")
    private String csvFilePath;

    @Value("${app.queue-name}")
    private String queueName;

    @Value("${app.chunk-size}")
    private int chunkSize;

    public CsvProducer(RabbitTemplate rabbitTemplate, ObjectMapper objectMapper) {
        this.rabbitTemplate = rabbitTemplate;
        this.objectMapper = objectMapper;
    }

    public void produce() {
        System.out.println("Producer starting — reading file: " + csvFilePath);
        long startTime = System.currentTimeMillis();

        try (Reader reader = new FileReader(csvFilePath);
             CSVParser csvParser = new CSVParser(reader,
                     CSVFormat.DEFAULT
                             .withFirstRecordAsHeader()
                             .withIgnoreHeaderCase()
                             .withTrim())) {

            List<Map<String, String>> batch = new ArrayList<>();
            long totalSent = 0;
            int chunkNumber = 0;

            for (CSVRecord record : csvParser) {
                Map<String, String> row = new HashMap<>();
                for (String header : csvParser.getHeaderNames()) {
                    row.put(header, record.get(header));
                }
                batch.add(row);

                if (batch.size() == chunkSize) {
                    sendBatch(batch, chunkNumber++);
                    totalSent += batch.size();
                    batch.clear();

                    long elapsed = System.currentTimeMillis() - startTime;
                    long rate = totalSent / (elapsed / 1000 + 1);
                    long remaining = (5_752_677 - totalSent) / (rate + 1);
                    System.out.printf("Chunk %d sent — %,d records — %,d rec/sec — %ds remaining%n",
                            chunkNumber, totalSent, rate, remaining);
                }
            }

            // Send remaining
            if (!batch.isEmpty()) {
                sendBatch(batch, chunkNumber++);
                totalSent += batch.size();
            }

            long elapsed = System.currentTimeMillis() - startTime;
            System.out.printf("Producer done — %d chunks — %,d records — %ds%n",
                    chunkNumber, totalSent, elapsed / 1000);

        } catch (Exception e) {
            System.err.println("Producer error: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private void sendBatch(List<Map<String, String>> batch, int chunkNumber) {
        try {
            String json = objectMapper.writeValueAsString(batch);
            rabbitTemplate.convertAndSend(queueName, json);
        } catch (Exception e) {
            System.err.println("Failed to send chunk " + chunkNumber + ": " + e.getMessage());
        }
    }
}