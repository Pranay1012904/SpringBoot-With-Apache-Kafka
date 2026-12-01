package com.kafka.consumer.service;

import com.kafka.consumer.dto.Pojo_1;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class KafkaMessageListener {

    @KafkaListener(topics = "customTopic_2", groupId = "consumer_group_2")
    public void consumeMessage(Pojo_1 message){
        log.info("consumer-1 message:{}",message.toString());
    }
}
