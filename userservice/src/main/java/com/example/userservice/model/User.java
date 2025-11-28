package com.example.userservice.model;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

@Document(collection = "users")
public class User {
    @Id
    private String id;
    private String name;
    private int registeredObjects; // Счетчик

    public User() {}

    public User(String id, String name) {
        this.id = id;
        this.name = name;
        this.registeredObjects = 0;
    }

    // --- ГЕТТЕРЫ И СЕТТЕРЫ (Вручную) ---

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public int getRegisteredObjects() {
        return registeredObjects;
    }

    public void setRegisteredObjects(int registeredObjects) {
        this.registeredObjects = registeredObjects;
    }
}