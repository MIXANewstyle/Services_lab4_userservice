package com.example.userservice.service;

import com.example.userservice.model.User;
import com.example.userservice.repository.UserRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Optional;

@Service
public class UserKafkaService {

    private final UserRepository userRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public UserKafkaService(UserRepository userRepository, KafkaTemplate<String, String> kafkaTemplate) {
        this.userRepository = userRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    // Слушаем тему "car_created"
    @KafkaListener(topics = "car_created", groupId = "user_group")
    public void listenCarCreated(String message) {
        try {
            System.out.println(">>> USER SERVICE получил сообщение: " + message);

            // 1. Распаковываем JSON (ожидаем там carId и userId)
            CarCreatedEvent event = objectMapper.readValue(message, CarCreatedEvent.class);

            // 2. Ищем пользователя и увеличиваем счетчик
            Optional<User> userOpt = userRepository.findById(event.getUserId());
            if (userOpt.isPresent()) {
                User user = userOpt.get();
                user.setRegisteredObjects(user.getRegisteredObjects() + 1);
                userRepository.save(user);
                System.out.println(">>> Счетчик пользователя обновлен: " + user.getRegisteredObjects());
            }

            // 3. Отправляем ответное письмо (Подтверждение)
            CarConfirmedEvent response = new CarConfirmedEvent();
            response.setCarId(event.getCarId());
            response.setConfirmationTime(LocalDateTime.now().toString());

            String responseJson = objectMapper.writeValueAsString(response);

            // Отправляем в другую тему "car_confirmed"
            kafkaTemplate.send("car_confirmed", responseJson);
            System.out.println(">>> Отправлено подтверждение: " + responseJson);

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    // Вспомогательные классы для JSON (DTO)

    public static class CarCreatedEvent {
        private String carId;
        private String userId;

        // Пустой конструктор нужен Jackson'у для чтения JSON
        public CarCreatedEvent() {
        }

        public String getCarId() {
            return carId;
        }

        public void setCarId(String carId) {
            this.carId = carId;
        }

        public String getUserId() {
            return userId;
        }

        public void setUserId(String userId) {
            this.userId = userId;
        }
    }

    public static class CarConfirmedEvent {
        private String carId;
        private String confirmationTime;

        public CarConfirmedEvent() {
        }

        public String getCarId() {
            return carId;
        }

        public void setCarId(String carId) {
            this.carId = carId;
        }

        public String getConfirmationTime() {
            return confirmationTime;
        }

        public void setConfirmationTime(String confirmationTime) {
            this.confirmationTime = confirmationTime;
        }
    }
}