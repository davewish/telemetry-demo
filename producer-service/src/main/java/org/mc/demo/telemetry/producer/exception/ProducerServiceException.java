package org.mc.demo.telemetry.producer.exception;

public class ProducerServiceException extends  RuntimeException{
 public ProducerServiceException(String message,Throwable cause){
   super(message,cause);
 }

}
