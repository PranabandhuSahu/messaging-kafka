FROM openjdk:17
VOLUME /tmp
COPY target/kafka-consumer-0.0.1.jar kafka.jar
ENTRYPOINT ["java","-jar","/kafka.jar"]
#readme
