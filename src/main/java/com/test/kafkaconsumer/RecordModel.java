package com.test.kafkaconsumer;

public class RecordModel {
		private String key;
		private String message;
		public RecordModel() {
			
		}
		public RecordModel(String key , String message) {
			this.key = key;
			this.message = message;
		}
		public String getKey() {
			return key;
		}
		public void setKey(String key) {
			this.key = key;
		}
		public String getMessage() {
			return message;
		}
		public void setMessage(String message) {
			this.message = message;
		}
		
}
