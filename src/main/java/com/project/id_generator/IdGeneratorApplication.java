package com.project.id_generator;

import com.project.id_generator.consumer.BatchConsumer;
import com.project.id_generator.producer.CsvProducer;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class IdGeneratorApplication implements CommandLineRunner {

	@Autowired
	private CsvProducer csvProducer;

	@Autowired
	private ConnectionFactory connectionFactory;

	@Value("${app.queue-name}")
	private String queueName;

	public static void main(String[] args) {
		SpringApplication.run(IdGeneratorApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		// Step 1 - Purge BEFORE consumers can grab anything
		System.out.println("Purging queue: " + queueName);
		try (Connection connection = connectionFactory.createConnection().getDelegate();
			 Channel channel = connection.createChannel()) {
			channel.queueDeclare(queueName, true, false, false, null);
			channel.queuePurge(queueName);
			System.out.println("Queue purged successfully");
		} catch (Exception e) {
			System.err.println("Could not purge queue: " + e.getMessage());
		}

		// Step 2 - Small pause to let consumers settle after purge
		Thread.sleep(3000);

		// Step 3 - Start timer
		long overallStart = System.currentTimeMillis();
		System.out.println("Process started at: " +
				java.time.LocalTime.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS));

		// Step 4 - Start producer
		System.out.println("Starting producer...");
		csvProducer.produce();

		long producerElapsed = System.currentTimeMillis() - overallStart;
		System.out.printf("Producer finished in %ds — consumers writing directly to MySQL%n",
				producerElapsed / 1000);
	}
}