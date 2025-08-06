package com.test.kafkaconsumer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.stream.Collectors;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.logging.log4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumerService {
	private KafkaTemplate<String, String> kafkaTemplate;
	org.slf4j.Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);
	private ArrayList<RecordModel> messages= new ArrayList<>();
	@Autowired
	public KafkaConsumerService(KafkaTemplate<String, String> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}
	@KafkaListener(topicPattern = ".*")
	public void listen(ConsumerRecord<String, String> record) {
		log.info(record.value());
		RecordModel r = new RecordModel();
		r.setKey(record.topic());
		r.setMessage(record.value());
		messages.add(r);
	}
	public ArrayList<RecordModel> readMessages(String topicName){
		ArrayList<RecordModel> new_messages = (ArrayList<RecordModel>) messages.stream().filter(rec->(rec.getKey().equalsIgnoreCase(topicName))).collect(Collectors.toList());
		messages.removeAll(new_messages);
		return new_messages;
	}
}
