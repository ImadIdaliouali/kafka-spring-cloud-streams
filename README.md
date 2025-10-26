# 📊 Kafka Spring Cloud Stream - Real-Time PageEvent Analytics

A real-time event streaming application built with **Spring Cloud Stream** and **Apache Kafka Streams** that simulates, processes, and visualizes web page analytics.

![Java](https://img.shields.io/badge/Java-21-orange)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.5.6-brightgreen)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Streams-blue)
![License](https://img.shields.io/badge/License-MIT-yellow)

---

## 🎯 Overview

This project demonstrates the power of event-driven architecture using Spring Cloud Stream with Kafka. It provides:

- **Event Production**: Generates random page view events automatically
- **Event Consumption**: Processes and logs events in real-time
- **Stream Analytics**: Performs windowed aggregations using Kafka Streams
- **Live Dashboard**: Visualizes analytics data with Smoothie Charts via Server-Sent Events (SSE)

---

## 🏗️ Architecture

```
┌─────────────────┐     ┌─────────────┐     ┌──────────────────┐
│  PageEvent      │────▶│   Kafka     │────▶│  KStream         │
│  Supplier       │     │   (T3)      │     │  Function        │
└─────────────────┘     └─────────────┘     └────────┬─────────┘
                                                     │
                                                     ▼
┌─────────────────┐     ┌─────────────┐     ┌──────────────────┐
│  Web Browser    │◀────│   REST API  │◀────│  Count Store     │
│  (Smoothie)     │ SSE │  /analytics │     │  (Windowed)      │
└─────────────────┘     └─────────────┘     └──────────────────┘
```

---

## 📁 Project Structure

```
src/
├── main/
│   ├── java/ma/imadidaliouali/kafkaspringcloudsteam/
│   │   ├── KafkaSpringCloudSteamApplication.java
│   │   ├── controllers/
│   │   │   └── PageEventController.java      # REST endpoints
│   │   ├── events/
│   │   │   └── PageEvent.java                # Event model
│   │   └── handlers/
│   │       └── PageEventHandler.java         # Stream processors
│   └── resources/
│       ├── application.properties            # Configuration
│       └── static/
│           └── index.html                    # Real-time dashboard
├── test/
└── compose.yml                               # Docker Kafka setup
```

---

## 🔧 Components

### 📌 PageEvent Model
```java
public record PageEvent(String name, String user, Date date, long duration) { }
```
An immutable Java record representing a page view event with:
- `name` - Page identifier (e.g., P1, P2)
- `user` - User identifier (e.g., U1, U2)
- `date` - Event timestamp
- `duration` - Time spent on page (milliseconds)

### 📌 Event Handlers

| Bean | Type | Description |
|------|------|-------------|
| `pageEventSupplier` | Supplier | Produces random events every 200ms |
| `pageEventConsumer` | Consumer | Logs received events to console |
| `KStreamFunction` | Function | Performs windowed count aggregation |

### 📌 Stream Processing Pipeline
1. **Filter** events with `duration > 100ms`
2. **Map** to key-value pairs `(pageName, duration)`
3. **Group** by page name
4. **Window** into 5-second tumbling windows
5. **Count** events per window
6. **Store** results in `count-store`

### 📌 REST Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/publish` | GET | Manually publish a PageEvent |
| `/analytics` | GET | SSE stream of real-time analytics |

---

## 🚀 Quick Start

### Prerequisites
- Java 21+
- Docker & Docker Compose
- Maven 3.8+

### 1. Start Kafka Infrastructure
```bash
docker-compose up -d
```

### 2. Verify Containers
```bash
docker ps
```

### 3. Run the Application
```bash
./mvnw spring-boot:run
```

### 4. Access the Dashboard
Open [http://localhost:8084/index.html](http://localhost:8084/index.html) in your browser.

### 5. Manual Event Publishing (Optional)
```bash
curl "http://localhost:8084/publish?name=P1&topic=T3"
```

---

## ⚙️ Configuration

Key properties in `application.properties`:

| Property | Value | Description |
|----------|-------|-------------|
| `server.port` | 8084 | Application port |
| `pageEventConsumer-in-0.destination` | T2 | Consumer input topic |
| `pageEventSupplier-out-0.destination` | T3 | Producer output topic |
| `KStreamFunction-in-0.destination` | T3 | Stream input topic |
| `KStreamFunction-out-0.destination` | T4 | Stream output topic |

---

## 📸 Screenshots

| Docker Containers | Real-time Dashboard |
|-------------------|---------------------|
| `docker ps` output | Live Smoothie chart |

---

## 🧠 Key Concepts

- **Spring Cloud Stream** - Framework for building event-driven microservices
- **Kafka Streams** - Client library for real-time stream processing
- **Server-Sent Events (SSE)** - Push real-time updates to browsers
- **Windowed Aggregation** - Time-based grouping for analytics
- **State Store** - Local queryable storage for stream results

---

## 📝 License

This project is licensed under the MIT License.

---

## 👤 Author

**Imad IDALI OUALI**
