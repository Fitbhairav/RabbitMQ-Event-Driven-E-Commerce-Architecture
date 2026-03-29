# RabbitMQ Event-Driven E-Commerce Architecture

This project is a fully-functional, event-driven E-Commerce simulation. It demonstrates how to loosely couple services using asynchronous messaging via **RabbitMQ** and **Django**. 

When an order is placed on the web interface, the Django application acts as a publisher. It hands off the request to the RabbitMQ broker, which then orchestrates the data flow across modular background workers (Inventory, Payment, Shipping, and Email notifications).

## 🚀 Getting Started

Follow these step-by-step instructions to get the application running on your local machine.

### Prerequisites

To run this project, you must have the following installed on your system:
- **Python 3.10+** (Ensure you check "Add Python to PATH" during installation)
- **Git**
- **Docker Desktop** (Required to run the RabbitMQ broker)

---

### Step 1: Clone the Repository
Open a terminal (such as PowerShell) and download the project files:
```powershell
git clone https://github.com/YourUsername/YourRepoName.git
cd YourRepoName
``` *(Note: Replace the URL above with your actual GitHub repository URL once pushed).*

### Step 2: Set Up the RabbitMQ Broker
We use Docker to instantly spin up a local RabbitMQ server. Run the following command inside the project directory:
```powershell
docker-compose up -d
```
You can access the RabbitMQ Management UI here once it boots up (~1 minute on first boot):
**URL:** [http://localhost:15672/](http://localhost:15672/)
**Username:** guest
**Password:** guest

### Step 3: Configure the Python Environment
Create a virtual environment to isolate the project's dependencies:
```powershell
python -m venv venv
```

Activate the virtual environment:
- **Windows (PowerShell):** `.\venv\Scripts\activate`
*(If you encounter an "Execution of scripts is disabled" error, temporarily bypass it by running: `Set-ExecutionPolicy Unrestricted -Scope Process` and then re-run the activation script)*
- **Mac/Linux:** `source venv/bin/activate`

Install the required Python packages:
```powershell
pip install -r requirements.txt
```

---

### Step 4: Start the Django Web Server
Open **Terminal 1**, ensure your virtual environment is activated, and start the Django frontend:
```powershell
python manage.py runserver
```
You can now access the frontend order form at `http://localhost:8000/orders/new/` *(Modify the path if your local Django urls are mapped differently)*.

---

### Step 5: Start the Microservices
This architecture relies on 4 independent workers functioning autonomously in the background. You will need to open **4 separate terminal windows** (or tabs), activate the virtual environment in **each one**, and run the services concurrently:

**Terminal 2:** Inventory Service
```powershell
.\venv\Scripts\activate
python services\inventory_service.py
```

**Terminal 3:** Payment Service
```powershell
.\venv\Scripts\activate
python services\payment_service.py
```

**Terminal 4:** Shipping Service (Topic-Based Routing)
```powershell
.\venv\Scripts\activate
python services\shipping_service.py
```

**Terminal 5:** Email Notification Service (Fanout Events Observer)
```powershell
.\venv\Scripts\activate
python services\email_notification_service.py
```

---

## 🏗️ Architecture Design

1. **Client layer:** Submits standard HTTP POST request via Django forms.
2. **Django (`orders/views.py`):** Operates exclusively as an AMQP **Publisher**. It places incoming HTTP orders onto multiple RabbitMQ Exchanges.
3. **`events_exchange` (Fanout):** Globally broadcasts generic system events (like `order_placed`, `order_shipped`) to any service listening. The Email Notification service is wired solely to this exchange.
4. **`inventory_req_exchange` (Direct):** Routes raw orders directly to stock management. If stock is available, it pushes the payload down a pipeline chain directly to the Payment queue.
5. **`dlx_payment` (Dead Letter Exchange):** Specifically engineered to catch, reroute, and quarantine rejected credit card transactions without crashing the main application thread.
6. **`shipping_topic` (Topic):** Implements dynamic logic wildcarding (e.g., `order.physical.express` vs `order.digital.download`).

## Contributing
*Feel free to branch and submit pull requests if you have any enhancements!*
