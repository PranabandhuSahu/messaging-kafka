package com.test.kafkaconsumer.controller;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collector;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.test.kafkaconsumer.KafkaConsumerService;
import com.test.kafkaconsumer.KafkaProducerService;
import com.test.kafkaconsumer.KafkaTopicService;
import com.test.kafkaconsumer.RecordModel;

@RestController
public class KafkaController {

	private KafkaTopicService topicService;
	private KafkaProducerService producerService;
	private KafkaConsumerService consumerService;
	@Autowired
	public KafkaController(KafkaTopicService topicService , KafkaProducerService producerService,KafkaConsumerService consumerService) {
		this.topicService = topicService;
		this.producerService = producerService;
		this.consumerService = consumerService;
	}
	@PostMapping("/createTopic")
	public String createTopic(@RequestParam String topicName ) {
		topicService.createTopic(topicName);
		return "kafkaTopicCreated";
	}
	@PostMapping("/sendMessage")
	public String sendMessage(@RequestParam String topicName , @RequestBody String message) {
		producerService.sendMessage(topicName,message);
		return "message sent";
	}
	@GetMapping("/getMessages")
	public ArrayList<RecordModel> getMessages(@RequestParam String topicName){
		//ArrayList<RecordModel> messages = (ArrayList<RecordModel>) consumerService.readMessages().stream().filter(rec->(rec.getKey().equalsIgnoreCase(topicName))).collect(Collectors.toList());
		ArrayList<RecordModel> messages = consumerService.readMessages(topicName);
		return messages;
	}
	@DeleteMapping("/deleteTopic")
	public String deleteTopic(@RequestParam String topicName) {
		boolean res = topicService.deleteTopic(topicName);
		if(!res) {
			return "Topic Not found";
		}
		return "Topic deleted";
	}
	@GetMapping("/getTopics")
	public Set<String> getTopics() throws InterruptedException, ExecutionException{
		return topicService.topicList();
	}
}
