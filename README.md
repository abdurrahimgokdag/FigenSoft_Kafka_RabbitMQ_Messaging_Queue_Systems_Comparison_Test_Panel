# Kafka & RabbitMQ Messaging Queue Systems Comparison Test Panel

## 📌 Project Description
A **web-based test panel** was developed to compare **Kafka** and **RabbitMQ** messaging queue systems more effectively.  
The panel allows users to input necessary parameters and performs message transmission via microservices.  

Docker is used to manage the messaging queue servers easily. The test panel displays detailed metrics such as **throughput, latency, delivery time, total messages sent and consumed, number of consumers, and queue-based message distribution**.  

All data is visualized with **user-friendly graphs**, enabling easy performance comparison between the two systems.  

---

## 🔑 Features
- Web-based test panel for Kafka and RabbitMQ  
- User input for message queue parameters  
- Microservice-based message transmission  
- Docker-based server management for both systems  
- Real-time visualization of throughput, latency, message count, consumer count, and queue distribution  

---

## 🛠️ Technologies Used
- **Frontend / Scripting:** HTML, CSS, JavaScript  
- **Backend:** Node.js, PHP, Flask  
- **Data Exchange:** JSON  
- **Containerization:** Docker  

---

## 💻 Installation / Kurulum
1. Clone this repository:
   ```bash
   git clone https://github.com/username/project-name.git
Ensure Node.js, PHP, Flask, Docker are installed.

Start Docker containers for Kafka and RabbitMQ:

bash
Copy code
docker-compose up -d
Open the project folder in your local web server or Node.js environment.

Open your browser and navigate to the project URL (e.g., http://localhost:5000).

🚀 Usage / Çalıştırma
Enter the required parameters for message transmission.

Run tests to transmit messages via Kafka or RabbitMQ.

View the results and performance metrics on interactive graphs.

Compare throughput, latency, message count, and consumer distribution between the two systems.

⚠️ Notes
Ensure Docker containers for Kafka and RabbitMQ are running before using the test panel.

This project is designed for web-based testing and visualization.

Data and visualizations are for testing and performance comparison purposes only.