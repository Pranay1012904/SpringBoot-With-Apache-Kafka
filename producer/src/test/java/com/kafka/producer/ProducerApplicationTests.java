package com.kafka.producer;

import com.kafka.producer.service.KafkaPublisher;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.util.Assert;

import java.util.concurrent.CompletableFuture;

import static org.mockito.Mockito.*;

@SpringBootTest
class ProducerApplicationTests {

	@InjectMocks
	KafkaPublisher kafkaPublisher;
	@Mock
	KafkaTemplate<String, Object> kafkaTemplate;

	@Test
	void testKafkaPublisher(){
		kafkaPublisher.produceToTopic("test");
	}

	@Test
	void produceToTopic_Success() {
		// Arrange
		String message = "Hello Kafka";
		RecordMetadata metadata = new RecordMetadata(
				new TopicPartition("customTopic_1", 0), 0L, 0, 0L, 0, 0
		);
		SendResult<String, Object> sendResult = mock(SendResult.class);
		when(sendResult.getRecordMetadata()).thenReturn(metadata);

		CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(sendResult);
		when(kafkaTemplate.send(eq("customTopic_1"), eq(message))).thenReturn(future);

		// Act
		kafkaPublisher.produceToTopic(message);

		// Assert
		verify(kafkaTemplate, times(1)).send("customTopic_1", message);
		verify(sendResult, times(1)).getRecordMetadata();
	}


	@Test
	void contextLoads() {
	}

}
