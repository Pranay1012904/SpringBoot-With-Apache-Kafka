package com.kafka.consumer;

import com.kafka.consumer.dto.Pojo_1;
import com.kafka.consumer.service.KafkaMessageListener;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
class ConsumerApplicationTests {

	@InjectMocks
	private KafkaMessageListener kafkaMessageListener;

	@Test
	void testKafkaMessageListener(){
		Pojo_1 pojo_1 = new Pojo_1();
		pojo_1.setId(1);
		pojo_1.setName("test");
		pojo_1.setContactNo("7890045673");
		pojo_1.setEmail("ron.jon@gmail.com");
		kafkaMessageListener.consumeMessage(pojo_1);
	}

	@Test
	void contextLoads() {
	}


}
