FamPay Payment Gateway API

A lightweight, developer-friendly payment verification API designed for integrating FamPay/UPI transaction verification into websites, applications, and automation projects.

🚀 Features

- Free API integration (subject to API provider availability and terms).
- UPI transaction verification.
- Transaction lookup using UTR.
- Transaction ID verification.
- Gmail-based transaction matching.
- REST API with JSON responses.
- Python Flask backend.
- Render deployment support.
- Simple integration for websites and applications.

📡 API Endpoints

1. API Health Check

GET /api/health

2. Verify Payment Using UTR

GET /api/fampay?utr=YOUR_UTR

3. Verify Payment Using Transaction ID

GET /api/fampay?transaction=TRANSACTION_ID

4. Verify Payment Using ID

GET /api/fampay?id=YOUR_UTR

🛠️ Technology Stack

- Python
- Flask
- Gmail IMAP
- REST API
- JSON
- Render Cloud Hosting

⚙️ Installation

git clone YOUR_REPOSITORY_URL
cd fampay-api
pip install -r requirements.txt
python fampay_api.py

🌐 Deployment on Render

1. Upload the project to GitHub.
2. Create a new Web Service on Render.
3. Connect your repository.
4. Set the build command:

pip install -r requirements.txt

5. Set the start command:

gunicorn fampay_api:app

6. Add your required environment variables:

EMAIL_ADDRESS=your-email@gmail.com
EMAIL_APP_PASS=your-gmail-app-password

🔐 Security

- Never publish Gmail App Passwords.
- Keep credentials in environment variables.
- Do not expose private transaction information.
- Verify payment amounts and transaction status on the server before providing a service.

📄 License

MIT License.

⚠️ Disclaimer

This project is an independent UPI transaction verification integration. It is not an official FamPay or FamApp product and is not affiliated with or endorsed by FamPay. API availability and verification accuracy depend on the underlying service and data source.

👨‍💻 Developer

Built for developers who need a simple UPI transaction verification API.
