package com.kafka.producer.service;

import com.kafka.producer.dto.Pojo_1;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaPublisher {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    public void produceToTopic(String message){
       CompletableFuture<SendResult<String, Object>> future= kafkaTemplate.send("customTopic_1", message);
        future.whenComplete((r,e)->{
            if(e==null){
                System.out.println("SENT MESSAGE TO TOPIC: "+message+" OFFSET: "
                +r.getRecordMetadata().offset());
            }else{
                System.out.println("UNABLE TO PRODUCE MESSAGE TO TOPIC: "+e.getMessage());
            }
        });
    }

    public void sendJSONEventToTopic(Pojo_1 message) {
        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send("customTopic_2", message);
        future.whenComplete((r, e) -> {
            if (e == null) {
                System.out.println("[ Sent Message=[ " + message.toString() + " ] with offset=[ " + r.getRecordMetadata().offset() + " ]]");
            } else {
                System.out.println("UNABLE TO PRODUCE MESSAGE TO TOPIC: " + e.getMessage());
            }
        });
    }
}
