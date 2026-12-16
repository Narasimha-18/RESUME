# HireFlow AI — Serverless AWS Resume Screening & Recruiter Insights Platform

HireFlow AI is a scalable, secure, and beginner-friendly recruitment automation platform built with **Python Flask**, **Boto3**, and **AWS** (**Amazon DynamoDB**, **Amazon SNS**, **AWS IAM**, and **Amazon EC2**). It eliminates manual resume screening bottlenecks by automatically parsing uploaded resumes, computing ATS match scores against role benchmarks, preserving an immutable candidate history timeline, and empowering recruiters with a real-time dashboard and intelligent chatbot.

---

## 1. Problem Statement & Solution

Recruiters often receive thousands of resumes per opening, making manual review slow, inconsistent, and error-prone. Legacy hiring workflows also lack real-time alerting, centralized candidate history, and fast conversational insights.

**HireFlow AI solves this with:**
- **Automated Resume Parsing & Scoring**: Supports `.pdf`, `.docx`, `.txt`, `.md`, or pasted text; extracts contact details, experience, education, and technical skills; computes a SHA-256 document checksum; and calculates a weighted ATS match score (0–100%).
- **Centralized Candidate History (DynamoDB)**: Every resume upload, AI evaluation, status change, recruiter note, and notification is stored as an immutable chronological event.
- **Real-Time Recruiter Alerts (Amazon SNS)**: Automatically dispatches email/SMS notifications via Amazon SNS whenever a candidate scores above the configured threshold (default `75%`) or advances to `Shortlisted`, `Interviewing`, or `Offered`.
- **Recruiter Dashboard & AI Chatbot**: Filterable pipeline views, visual analytics, and a natural-language chatbot grounded directly in live DynamoDB records.
- **Zero-Hardcoded-Credentials Security (AWS IAM + EC2)**: Designed to run on Amazon EC2 with an attached IAM Instance Profile role. Includes a safe **Local Demo Fallback Mode** so beginners can run and test the entire UI locally before provisioning AWS resources.

---

## 2. System Architecture

```mermaid
flowchart LR
    U["Recruiter Browser"] -->|"HTTP/HTTPS"| EC2["Amazon EC2 (Flask + Gunicorn)"]
    EC2 -->|"Temporary Credentials"| IAM["AWS IAM Role / Policy"]
    EC2 -->|"Boto3 PutItem / Query / Scan"| DDB["Amazon DynamoDB (4 Tables)"]
    EC2 -->|"Boto3 Publish"| SNS["Amazon SNS Topic"]
    SNS -->|"Email / SMS Alert"| R["Hiring Team"]
```

---

## 3. Folder Structure

All Python backend logic resides in `app.py`, all frontend HTML/CSS/JavaScript resides inside `templates/`, and **no `static/` folder is used**:

```text
hireflow-aws-platform/
├── app.py                  # Complete Flask backend, parser, chatbot & Boto3 AWS integrations
├── requirements.txt        # Python dependencies (Flask, Boto3, pypdf, Gunicorn, python-dotenv)
├── .env.example            # Environment variable template for AWS & Flask
├── README.md               # Complete project & AWS deployment documentation
└── templates/
    ├── index.html          # Resume upload, parsing, ATS scoring & job role creation
    ├── dashboard.html      # Recruiter analytics, candidate directory, history drawer & SNS logs
    ├── chatbot.html        # Intelligent recruiter assistant chatbot
    └── aws_status.html     # Live IAM, DynamoDB, SNS & EC2 diagnostics page
```

---

## 4. DynamoDB Database Design

HireFlow AI uses **4 dedicated Amazon DynamoDB tables**, all connected to `app.py` via Boto3 (`boto3.resource("dynamodb")`).

| Table Name | Partition Key (PK) | Sort Key (SK) | Purpose |
| :--- | :--- | :--- | :--- |
| `HireFlow_Jobs` | `job_id` (String) | — | Stores open job roles, minimum experience, required skills, and preferred skills. |
| `HireFlow_Candidates` | `candidate_id` (String) | — | Stores parsed candidate profiles, contact details, SHA-256 checksum, ATS match score, skills, and current stage. |
| `HireFlow_CandidateHistory` | `candidate_id` (String) | `event_timestamp` (String) | Stores chronological audit events (`RESUME_SCREENED`, `SNS_ALERT_SENT`, `STATUS_UPDATED`) for centralized candidate history. |
| `HireFlow_Notifications` | `notification_id` (String) | — | Logs every Amazon SNS publish attempt, SNS `MessageId`, delivery status, and payload summary. |

### How to Create the Tables Manually in AWS Console

Sign in to the **AWS Management Console**, choose your target region (e.g., `us-east-1`), open **DynamoDB → Tables → Create table**, and create each table below:

#### Table 1: `HireFlow_Jobs`
1. **Table name**: `HireFlow_Jobs`
2. **Partition key**: `job_id` — Type: **String**
3. **Sort key**: *(Leave blank)*
4. **Table settings**: Choose **Customize settings** → **Capacity mode: On-demand** (recommended for serverless scaling).
5. **Encryption at rest**: **Owned by Amazon DynamoDB** (default KMS encryption enabled).
6. Click **Create table**.

#### Table 2: `HireFlow_Candidates`
1. **Table name**: `HireFlow_Candidates`
2. **Partition key**: `candidate_id` — Type: **String**
3. **Sort key**: *(Leave blank)*
4. **Capacity mode**: **On-demand**, **Encryption at rest**: Enabled.
5. Click **Create table**.

#### Table 3: `HireFlow_CandidateHistory`
1. **Table name**: `HireFlow_CandidateHistory`
2. **Partition key**: `candidate_id` — Type: **String**
3. **Sort key**: `event_timestamp` — Type: **String** *(allows fast chronological `query()` per candidate)*
4. **Capacity mode**: **On-demand**, **Encryption at rest**: Enabled.
5. Click **Create table**.

#### Table 4: `HireFlow_Notifications`
1. **Table name**: `HireFlow_Notifications`
2. **Partition key**: `notification_id` — Type: **String**
3. **Sort key**: *(Leave blank)*
4. **Capacity mode**: **On-demand**, **Encryption at rest**: Enabled.
5. Click **Create table**.

> **Note:** On first request to `/api/jobs`, if `HireFlow_Jobs` is active and empty, `app.py` automatically seeds 4 starter job postings so you can start screening resumes immediately.

---

## 5. Amazon SNS Setup Guide

1. Open **Amazon SNS** in the AWS Management Console (same region as your DynamoDB tables, e.g., `us-east-1`).
2. Go to **Topics → Create topic**:
   - **Type**: **Standard**
   - **Name**: `HireFlow-Recruiter-Alerts`
   - Click **Create topic** and copy the **Topic ARN** (e.g., `arn:aws:sns:us-east-1:123456789012:HireFlow-Recruiter-Alerts`).
3. Create a subscription so recruiters receive alerts:
   - Click **Create subscription**
   - **Protocol**: **Email** (or **SMS**)
   - **Endpoint**: Your recruiter email address (e.g., `recruiter@company.com`)
   - Open your inbox and click **Confirm subscription**.
4. Set `SNS_TOPIC_ARN` in your `.env` file to the Topic ARN.

---

## 6. AWS IAM Security Setup

Follow least-privilege access by creating an IAM Policy scoped strictly to HireFlow's 4 DynamoDB tables and SNS topic.

1. Open **AWS IAM → Policies → Create policy → JSON** and paste (replace `<REGION>` and `<ACCOUNT_ID>`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "HireFlowDynamoDBAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:DescribeTable",
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Query",
        "dynamodb:Scan"
      ],
      "Resource": [
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/HireFlow_Jobs",
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/HireFlow_Candidates",
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/HireFlow_CandidateHistory",
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/HireFlow_Notifications"
      ]
    },
    {
      "Sid": "HireFlowSNSAccess",
      "Effect": "Allow",
      "Action": [
        "sns:Publish",
        "sns:GetTopicAttributes"
      ],
      "Resource": "arn:aws:sns:<REGION>:<ACCOUNT_ID>:HireFlow-Recruiter-Alerts"
    }
  ]
}
```

2. Name the policy `HireFlowAppPolicy`.
3. **For Amazon EC2 deployment (Recommended)**:
   - Open **IAM → Roles → Create role → AWS service → EC2**.
   - Attach `HireFlowAppPolicy` and name the role `HireFlowEC2Role`.
   - Attach `HireFlowEC2Role` to your EC2 instance (no `AWS_ACCESS_KEY_ID` needed in `.env`!).
4. **For Local Testing with AWS**:
   - Create an IAM User with `HireFlowAppPolicy`, generate an Access Key, and run `aws configure` or add keys to `.env` (never commit `.env`).

---

## 7. Running Locally

```bash
# 1. Navigate to the project folder
cd hireflow-aws-platform

# 2. Create and activate a virtual environment
python -m venv venv
# Windows PowerShell:
.\venv\Scripts\Activate.ps1
# macOS/Linux:
# source venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Configure environment variables
cp .env.example .env
# Edit .env with your AWS_REGION, SNS_TOPIC_ARN, etc.

# 5. Start Flask
python app.py
```

Open `http://127.0.0.1:5000` in your browser:
- `/` — Resume Upload & Real-Time ATS Screening
- `/dashboard` — Recruiter Analytics, Candidate Directory & Centralized History
- `/chatbot` — Intelligent Recruiter Assistant Chatbot
- `/aws-status` — Live IAM, DynamoDB, SNS & EC2 Diagnostics

> **Beginner Note:** If AWS credentials or DynamoDB tables are not set up yet, `ALLOW_LOCAL_FALLBACK=true` lets you explore every feature immediately in **Local Demo Mode**. Set `ALLOW_LOCAL_FALLBACK=false` in production to enforce live AWS DynamoDB.

---

## 8. Deploying on Amazon EC2

1. **Launch an EC2 Instance**:
   - AMI: **Amazon Linux 2023** or **Ubuntu 24.04 LTS** (`t3.micro` or `t3.small`).
   - **IAM instance profile**: Select `HireFlowEC2Role`.
   - **Security Group inbound rules**: Allow SSH (`22`) from your IP, HTTP (`80`) or custom TCP (`5000`) from your target users/load balancer.
2. **Install & Run on EC2**:

```bash
sudo dnf update -y && sudo dnf install -y python3 python3-pip git   # Amazon Linux 2023
# (On Ubuntu: sudo apt update && sudo apt install -y python3-venv python3-pip)

cd /opt
# Copy or clone the hireflow-aws-platform folder here, then:
cd hireflow-aws-platform
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# Edit .env: set AWS_REGION, SNS_TOPIC_ARN, ALLOW_LOCAL_FALLBACK=false, FLASK_SECRET_KEY

# Run with Gunicorn (production WSGI server)
gunicorn --workers 3 --bind 0.0.0.0:5000 app:app
```

3. **Optional Systemd Service (`/etc/systemd/system/hireflow.service`)**:

```ini
[Unit]
Description=HireFlow AI Flask Application
After=network.target

[Service]
User=ec2-user
WorkingDirectory=/opt/hireflow-aws-platform
EnvironmentFile=/opt/hireflow-aws-platform/.env
ExecStart=/opt/hireflow-aws-platform/venv/bin/gunicorn --workers 3 --bind 0.0.0.0:5000 app:app
Restart=always

[Install]
WantedBy=multi-user.target
```

Enable and start:
```bash
sudo systemctl daemon-reload
sudo systemctl enable --now hireflow
```

Verify health check at `http://<EC2_PUBLIC_IP>:5000/health` and inspect AWS connectivity at `http://<EC2_PUBLIC_IP>:5000/aws-status`.

---

## 9. REST API Summary

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | EC2 / Load Balancer health check |
| `GET` | `/api/aws-status` | Live IAM, DynamoDB (4 tables), SNS & EC2 diagnostics |
| `GET` | `/api/jobs` | List all job benchmarks from `HireFlow_Jobs` |
| `POST` | `/api/jobs` | Create a new job benchmark |
| `POST` | `/api/screen` | Upload/paste resume, parse, score, save history, trigger SNS |
| `GET` | `/api/candidates` | Search & filter screened candidates |
| `GET` | `/api/candidates/<id>` | Get candidate profile + centralized history timeline |
| `PATCH` | `/api/candidates/<id>` | Update status/notes, log history & optionally send SNS alert |
| `DELETE` | `/api/candidates/<id>` | Delete a candidate record |
| `POST` | `/api/candidates/<id>/notify` | Manually publish an Amazon SNS alert |
| `GET` | `/api/analytics` | Aggregated KPIs, stage counts, score & skill metrics |
| `GET` | `/api/notifications` | List Amazon SNS notification audit logs |
| `POST` | `/api/chat` | Query the intelligent recruiter chatbot |
