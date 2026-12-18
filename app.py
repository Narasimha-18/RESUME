"""
HireFlow AI - Serverless AWS Resume Screening & Recruiter Insights Platform
===========================================================================
Backend built with Python Flask and Boto3 for AWS integration:
  - Amazon DynamoDB (4 tables: Jobs, Candidates, CandidateHistory, Notifications)
  - Amazon SNS (real-time recruiter alerts for top candidates & status updates)
  - AWS IAM (least-privilege credentials via IAM Roles on EC2 or IAM Users)
  - Amazon EC2 (production deployment ready with /health check & Gunicorn support)
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import re
import urllib.error
import urllib.request
import uuid
import xml.etree.ElementTree as ET
import zipfile
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from flask import Flask, jsonify, render_template, request
# ---------------- AWS CONNECTION ----------------
REGION = os.environ.get("AWS_REGION", "ap-southeast-2")

dynamodb = boto3.resource('dynamodb', region_name=REGION)
sns = boto3.client('sns', region_name=REGION)

users_table = dynamodb.Table('HireFlow_CandidateHistory')
data_table = dynamodb.Table('HireFlow_Candidates')

SNS_TOPIC_ARN = "arn:aws:sns:ap-southeast-2:823909001715:resumemsg:f5679dd6-9039-4b75-b7b6-8e36b86f7dea"

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

try:
    from pypdf import PdfReader
except ImportError:
    PdfReader = None


# ---------------------------------------------------------------------------
# Logging & Flask App Initialization
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("HireFlowAI")

app = Flask(__name__, template_folder="templates")
app.config["SECRET_KEY"] = os.getenv(
    "FLASK_SECRET_KEY", "hireflow-dev-secret-change-in-prod"
)
app.config["MAX_CONTENT_LENGTH"] = 10 * 1024 * 1024  # 10 MB max upload size


# ---------------------------------------------------------------------------
# AWS & Application Configuration
# ---------------------------------------------------------------------------
AWS_REGION = os.getenv("AWS_REGION", "ap-southeast-2")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()
SNS_SCORE_THRESHOLD = int(os.getenv("SNS_SCORE_THRESHOLD", "75"))
ALLOW_LOCAL_FALLBACK = os.getenv("ALLOW_LOCAL_FALLBACK", "true").lower() == "true"

TABLE_NAMES = {
    "jobs": os.getenv("DYNAMODB_JOBS_TABLE", "HireFlow_Jobs"),
    "candidates": os.getenv("DYNAMODB_CANDIDATES_TABLE", "HireFlow_Candidates"),
    "history": os.getenv("DYNAMODB_HISTORY_TABLE", "HireFlow_CandidateHistory"),
    "notifications": os.getenv("DYNAMODB_NOTIFICATIONS_TABLE", "HireFlow_Notifications"),
}

VALID_STATUSES = ["New", "Shortlisted", "Interviewing", "Offered", "Rejected"]


# ---------------------------------------------------------------------------
# Helper Functions: Timestamps & DynamoDB Decimal Conversion
# ---------------------------------------------------------------------------
def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_dynamodb_safe(obj):
    """Recursively convert floats to Decimal for Boto3 DynamoDB compatibility."""
    if isinstance(obj, float):
        return Decimal(str(round(obj, 4)))
    if isinstance(obj, dict):
        return {k: to_dynamodb_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [to_dynamodb_safe(v) for v in obj]
    return obj


def from_dynamodb_safe(obj):
    """Recursively convert DynamoDB Decimal values into standard Python int/float."""
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, dict):
        return {k: from_dynamodb_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_dynamodb_safe(v) for v in obj]
    return obj


# ---------------------------------------------------------------------------
# Seed Data (Used to initialize default jobs or Local Demo Fallback)
# ---------------------------------------------------------------------------
DEFAULT_JOBS = [
    {
        "job_id": "job-cloud-001",
        "title": "Senior AWS Cloud Engineer",
        "department": "Cloud Infrastructure",
        "location": "Remote / Hybrid",
        "min_experience": 4,
        "required_skills": ["AWS", "Python", "DynamoDB", "Terraform", "Docker", "IAM"],
        "preferred_skills": ["SNS", "EC2", "Kubernetes", "CI/CD", "Linux", "Lambda"],
        "description": "Design scalable, secure serverless and containerized AWS architectures using DynamoDB, SNS, IAM, and EC2.",
        "created_at": "2026-12-01T09:00:00Z",
    },
    {
        "job_id": "job-backend-002",
        "title": "Python Backend Developer",
        "department": "Platform Engineering",
        "location": "New York, NY",
        "min_experience": 2,
        "required_skills": ["Python", "Flask", "REST API", "SQL", "AWS", "Git"],
        "preferred_skills": ["Boto3", "DynamoDB", "Docker", "Pytest", "Redis"],
        "description": "Build high-throughput Flask microservices, integrate AWS SDKs, and maintain reliable REST APIs.",
        "created_at": "2026-12-02T10:30:00Z",
    },
    {
        "job_id": "job-ml-003",
        "title": "Applied AI / NLP Engineer",
        "department": "Data & Intelligence",
        "location": "San Francisco, CA",
        "min_experience": 3,
        "required_skills": ["Python", "NLP", "Machine Learning", "SQL", "AWS", "REST API"],
        "preferred_skills": ["PyTorch", "Transformers", "Docker", "FastAPI", "DynamoDB"],
        "description": "Develop automated document parsing, semantic skill matching, and conversational AI workflows.",
        "created_at": "2026-12-03T14:00:00Z",
    },
    {
        "job_id": "job-devops-004",
        "title": "Site Reliability Engineer (SRE)",
        "department": "Reliability & Security",
        "location": "Austin, TX",
        "min_experience": 3,
        "required_skills": ["AWS", "EC2", "Linux", "Docker", "CI/CD", "Monitoring"],
        "preferred_skills": ["Terraform", "Kubernetes", "Python", "SNS", "IAM", "CloudWatch"],
        "description": "Ensure 99.99% uptime across AWS EC2 fleets, automated alerting pipelines, and IAM security controls.",
        "created_at": "2026-12-04T11:15:00Z",
    },
]

DEMO_CANDIDATES = [
    {
        "candidate_id": "cand-demo-101",
        "name": "Aarav Mehta",
        "email": "aarav.mehta@example.com",
        "phone": "+1 (555) 234-8910",
        "location": "Seattle, WA",
        "experience_years": 6,
        "education": "M.S. in Computer Science",
        "job_id": "job-cloud-001",
        "job_title": "Senior AWS Cloud Engineer",
        "match_score": 92,
        "matched_skills": ["AWS", "Python", "DynamoDB", "Terraform", "Docker", "IAM", "SNS", "EC2", "Kubernetes"],
        "missing_skills": [],
        "extra_skills": ["Linux", "CI/CD", "Lambda"],
        "all_skills": ["AWS", "Python", "DynamoDB", "Terraform", "Docker", "IAM", "SNS", "EC2", "Kubernetes", "Linux", "CI/CD", "Lambda"],
        "status": "Shortlisted",
        "recommendation": "Strong Fit - Fast Track",
        "ai_summary": "Aarav Mehta brings 6 years of experience matching 100% of required skills for Senior AWS Cloud Engineer, including hands-on AWS, DynamoDB, IAM, SNS, and EC2 expertise.",
        "recruiter_notes": "Strong serverless architecture background. Ready for technical panel.",
        "filename": "aarav_mehta_resume.pdf",
        "document_hash": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "resume_excerpt": "Senior Cloud Engineer with 6+ years building AWS serverless pipelines with DynamoDB, SNS, IAM, EC2, Terraform, Docker, and Python.",
        "created_at": "2026-12-10T10:15:00Z",
        "updated_at": "2026-12-12T15:20:00Z",
    },
    {
        "candidate_id": "cand-demo-102",
        "name": "Elena Rostova",
        "email": "elena.rostova@example.com",
        "phone": "+1 (555) 892-3314",
        "location": "New York, NY",
        "experience_years": 4,
        "education": "B.S. in Software Engineering",
        "job_id": "job-backend-002",
        "job_title": "Python Backend Developer",
        "match_score": 86,
        "matched_skills": ["Python", "Flask", "REST API", "SQL", "AWS", "Git", "Boto3", "DynamoDB"],
        "missing_skills": [],
        "extra_skills": ["Docker", "Redis"],
        "all_skills": ["Python", "Flask", "REST API", "SQL", "AWS", "Git", "Boto3", "DynamoDB", "Docker", "Redis"],
        "status": "Interviewing",
        "recommendation": "Strong Fit - Fast Track",
        "ai_summary": "Elena Rostova has 4 years of backend engineering experience with deep Flask, Boto3, DynamoDB, and REST API delivery.",
        "recruiter_notes": "Passed system design screen; scheduled final interview.",
        "filename": "elena_rostova_cv.txt",
        "document_hash": "8f434346648f6b96df89dda901c5176b10a6d83961dd3c1ac88b59b2dc327aa4",
        "resume_excerpt": "Backend Developer specializing in Python Flask APIs, AWS Boto3 SDK, DynamoDB data modeling, PostgreSQL, and Docker.",
        "created_at": "2026-12-11T14:05:00Z",
        "updated_at": "2026-12-14T09:45:00Z",
    },
    {
        "candidate_id": "cand-demo-103",
        "name": "Marcus Vance",
        "email": "marcus.vance@example.com",
        "phone": "+1 (555) 441-7720",
        "location": "Austin, TX",
        "experience_years": 3,
        "education": "B.Tech in Information Technology",
        "job_id": "job-devops-004",
        "job_title": "Site Reliability Engineer (SRE)",
        "match_score": 78,
        "matched_skills": ["AWS", "EC2", "Linux", "Docker", "CI/CD"],
        "missing_skills": ["Monitoring"],
        "extra_skills": ["Python", "CloudWatch", "IAM"],
        "all_skills": ["AWS", "EC2", "Linux", "Docker", "CI/CD", "Python", "CloudWatch", "IAM"],
        "status": "New",
        "recommendation": "Strong Fit - Fast Track",
        "ai_summary": "Marcus Vance matches 5 of 6 required SRE skills with solid AWS EC2, Linux, and CI/CD automation experience.",
        "recruiter_notes": "Auto-flagged by SNS threshold rule.",
        "filename": "marcus_vance_sre.pdf",
        "document_hash": "2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae",
        "resume_excerpt": "Site Reliability Engineer managing EC2 auto-scaling groups, GitHub Actions CI/CD, Docker containers, and CloudWatch alarms.",
        "created_at": "2026-12-13T16:40:00Z",
        "updated_at": "2026-12-13T16:40:00Z",
    },
    {
        "candidate_id": "cand-demo-104",
        "name": "Priya Nair",
        "email": "priya.nair@example.com",
        "phone": "+1 (555) 609-1182",
        "location": "San Jose, CA",
        "experience_years": 2,
        "education": "M.S. in Data Science",
        "job_id": "job-ml-003",
        "job_title": "Applied AI / NLP Engineer",
        "match_score": 68,
        "matched_skills": ["Python", "NLP", "Machine Learning", "SQL"],
        "missing_skills": ["AWS", "REST API"],
        "extra_skills": ["PyTorch", "Transformers"],
        "all_skills": ["Python", "NLP", "Machine Learning", "SQL", "PyTorch", "Transformers"],
        "status": "New",
        "recommendation": "Good Fit - Review",
        "ai_summary": "Priya Nair shows strong NLP and PyTorch fundamentals (68% match), though production AWS and REST API deployment skills were not explicitly listed.",
        "recruiter_notes": "Good academic NLP portfolio; verify API deployment experience.",
        "filename": "priya_nair_nlp.docx",
        "document_hash": "4b227777d4dd1fc61c6f884f48641d02b4d121d3fd328cb08b5531fcacdabf8a",
        "resume_excerpt": "Applied AI researcher experienced in Python, NLP text classification, Transformers, PyTorch, and SQL analytics.",
        "created_at": "2026-12-14T11:10:00Z",
        "updated_at": "2026-12-14T11:10:00Z",
    },
]

DEMO_HISTORY = [
    {
        "candidate_id": "cand-demo-101",
        "event_timestamp": "2026-12-10T10:15:00Z#init",
        "event_type": "RESUME_SCREENED",
        "actor": "HireFlow AI Engine",
        "details": "Resume parsed and scored 92% against Senior AWS Cloud Engineer.",
    },
    {
        "candidate_id": "cand-demo-101",
        "event_timestamp": "2026-12-10T10:15:02Z#sns",
        "event_type": "SNS_ALERT_SENT",
        "actor": "Amazon SNS",
        "details": "Automatic high-score alert dispatched (>= 75% threshold).",
    },
    {
        "candidate_id": "cand-demo-101",
        "event_timestamp": "2026-12-12T15:20:00Z#stat",
        "event_type": "STATUS_UPDATED",
        "actor": "Recruiter",
        "details": "Status changed from New to Shortlisted. Note: Strong serverless architecture background.",
    },
    {
        "candidate_id": "cand-demo-102",
        "event_timestamp": "2026-12-11T14:05:00Z#init",
        "event_type": "RESUME_SCREENED",
        "actor": "HireFlow AI Engine",
        "details": "Resume parsed and scored 86% against Python Backend Developer.",
    },
    {
        "candidate_id": "cand-demo-102",
        "event_timestamp": "2026-12-14T09:45:00Z#stat",
        "event_type": "STATUS_UPDATED",
        "actor": "Recruiter",
        "details": "Status changed to Interviewing. Note: Passed system design screen; scheduled final interview.",
    },
    {
        "candidate_id": "cand-demo-103",
        "event_timestamp": "2026-12-13T16:40:00Z#init",
        "event_type": "RESUME_SCREENED",
        "actor": "HireFlow AI Engine",
        "details": "Resume parsed and scored 78% against Site Reliability Engineer (SRE).",
    },
    {
        "candidate_id": "cand-demo-104",
        "event_timestamp": "2026-12-14T11:10:00Z#init",
        "event_type": "RESUME_SCREENED",
        "actor": "HireFlow AI Engine",
        "details": "Resume parsed and scored 68% against Applied AI / NLP Engineer.",
    },
]

DEMO_NOTIFICATIONS = [
    {
        "notification_id": "notif-demo-001",
        "candidate_id": "cand-demo-101",
        "candidate_name": "Aarav Mehta",
        "event_type": "HIGH_SCORE_MATCH",
        "score": 92,
        "subject": "[HireFlow AI] Top Candidate Alert: Aarav Mehta (92%)",
        "message": "Aarav Mehta scored 92% for Senior AWS Cloud Engineer.",
        "sns_message_id": "demo-msg-101",
        "delivery_status": "SIMULATED",
        "created_at": "2026-12-10T10:15:02Z",
    },
    {
        "notification_id": "notif-demo-002",
        "candidate_id": "cand-demo-102",
        "candidate_name": "Elena Rostova",
        "event_type": "HIGH_SCORE_MATCH",
        "score": 86,
        "subject": "[HireFlow AI] Top Candidate Alert: Elena Rostova (86%)",
        "message": "Elena Rostova scored 86% for Python Backend Developer.",
        "sns_message_id": "demo-msg-102",
        "delivery_status": "SIMULATED",
        "created_at": "2026-12-11T14:05:02Z",
    },
]


# ---------------------------------------------------------------------------
# AWS Service Manager (DynamoDB + SNS + IAM/STS + EC2 + Safe Local Fallback)
# ---------------------------------------------------------------------------
class AWSServiceManager:
    """Handles all Boto3 interactions with Amazon DynamoDB, SNS, STS/IAM, and EC2."""

    def __init__(self):
        self.region = AWS_REGION
        self.session = boto3.session.Session(region_name=self.region)
        self.dynamodb = self.session.resource("dynamodb")
        self.dynamodb_client = self.session.client("dynamodb")
        self.sns_client = self.session.client("sns")
        self.sts_client = self.session.client("sts")

        self.tables = {
            key: self.dynamodb.Table(name) for key, name in TABLE_NAMES.items()
        }

        # Local in-memory fallback store (only active when AWS is unreachable and ALLOW_LOCAL_FALLBACK=true)
        self._local_store = {
            "jobs": [dict(j) for j in DEFAULT_JOBS],
            "candidates": [dict(c) for c in DEMO_CANDIDATES],
            "history": [dict(h) for h in DEMO_HISTORY],
            "notifications": [dict(n) for n in DEMO_NOTIFICATIONS],
        }
        self._last_mode = "checking"
        self._aws_check_cache = {"checked_at": 0.0, "available": False}

    def _is_aws_available(self) -> bool:
        """Check whether AWS credentials and primary DynamoDB tables are accessible (cached 15s)."""
        now_ts = datetime.now(timezone.utc).timestamp()
        if now_ts - self._aws_check_cache["checked_at"] < 15.0:
            return self._aws_check_cache["available"]
        try:
            self.dynamodb_client.describe_table(TableName=TABLE_NAMES["jobs"])
            self.dynamodb_client.describe_table(TableName=TABLE_NAMES["candidates"])
            self._last_mode = "aws_dynamodb"
            self._aws_check_cache = {"checked_at": now_ts, "available": True}
            return True
        except (NoCredentialsError, ClientError, BotoCoreError) as exc:
            if ALLOW_LOCAL_FALLBACK:
                logger.warning("AWS DynamoDB unavailable (%s). Using local fallback mode.", exc)
                self._last_mode = "local_fallback"
                self._aws_check_cache = {"checked_at": now_ts, "available": False}
                return False
            raise

    @property
    def active_mode(self) -> str:
        return self._last_mode

    # ---- Jobs Operations ----
    def list_jobs(self) -> list:
        if self._is_aws_available():
            resp = self.tables["jobs"].scan()
            items = [from_dynamodb_safe(i) for i in resp.get("Items", [])]
            if not items:
                for job in DEFAULT_JOBS:
                    self.tables["jobs"].put_item(Item=to_dynamodb_safe(job))
                items = [dict(j) for j in DEFAULT_JOBS]
            items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
            return items
        return sorted(self._local_store["jobs"], key=lambda x: x.get("created_at", ""), reverse=True)

    def get_job(self, job_id: str) -> dict | None:
        if self._is_aws_available():
            resp = self.tables["jobs"].get_item(Key={"job_id": job_id})
            item = resp.get("Item")
            return from_dynamodb_safe(item) if item else None
        return next((j for j in self._local_store["jobs"] if j["job_id"] == job_id), None)

    def create_job(self, job_data: dict) -> dict:
        if self._is_aws_available():
            self.tables["jobs"].put_item(Item=to_dynamodb_safe(job_data))
        else:
            self._local_store["jobs"].insert(0, job_data)
        return job_data

    # ---- Candidates Operations ----
    def list_candidates(self) -> list:
        if self._is_aws_available():
            resp = self.tables["candidates"].scan()
            items = [from_dynamodb_safe(i) for i in resp.get("Items", [])]
            while "LastEvaluatedKey" in resp:
                resp = self.tables["candidates"].scan(
                    ExclusiveStartKey=resp["LastEvaluatedKey"]
                )
                items.extend(from_dynamodb_safe(i) for i in resp.get("Items", []))
            items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
            return items
        return sorted(
            self._local_store["candidates"],
            key=lambda x: x.get("created_at", ""),
            reverse=True,
        )

    def get_candidate(self, candidate_id: str) -> dict | None:
        if self._is_aws_available():
            resp = self.tables["candidates"].get_item(Key={"candidate_id": candidate_id})
            item = resp.get("Item")
            return from_dynamodb_safe(item) if item else None
        return next(
            (c for c in self._local_store["candidates"] if c["candidate_id"] == candidate_id),
            None,
        )

    def save_candidate(self, candidate_data: dict) -> dict:
        if self._is_aws_available():
            self.tables["candidates"].put_item(Item=to_dynamodb_safe(candidate_data))
        else:
            self._local_store["candidates"] = [
                c
                for c in self._local_store["candidates"]
                if c["candidate_id"] != candidate_data["candidate_id"]
            ]
            self._local_store["candidates"].insert(0, candidate_data)
        return candidate_data

    def update_candidate(self, candidate_id: str, status: str | None, notes: str | None) -> dict | None:
        updated_at = utc_now_iso()
        if self._is_aws_available():
            expr_parts = ["updated_at = :u"]
            expr_values = {":u": updated_at}
            expr_names = {}
            if status:
                expr_parts.append("#st = :s")
                expr_values[":s"] = status
                expr_names["#st"] = "status"
            if notes is not None:
                expr_parts.append("recruiter_notes = :n")
                expr_values[":n"] = notes

            kwargs = {
                "Key": {"candidate_id": candidate_id},
                "UpdateExpression": "SET " + ", ".join(expr_parts),
                "ExpressionAttributeValues": to_dynamodb_safe(expr_values),
                "ReturnValues": "ALL_NEW",
            }
            if expr_names:
                kwargs["ExpressionAttributeNames"] = expr_names
            resp = self.tables["candidates"].update_item(**kwargs)
            return from_dynamodb_safe(resp.get("Attributes", {}))

        for cand in self._local_store["candidates"]:
            if cand["candidate_id"] == candidate_id:
                if status:
                    cand["status"] = status
                if notes is not None:
                    cand["recruiter_notes"] = notes
                cand["updated_at"] = updated_at
                return cand
        return None

    def delete_candidate(self, candidate_id: str) -> bool:
        if self._is_aws_available():
            self.tables["candidates"].delete_item(Key={"candidate_id": candidate_id})
            return True
        before = len(self._local_store["candidates"])
        self._local_store["candidates"] = [
            c for c in self._local_store["candidates"] if c["candidate_id"] != candidate_id
        ]
        return len(self._local_store["candidates"]) < before

    # ---- Centralized Candidate History Operations ----
    def add_history_event(
        self, candidate_id: str, event_type: str, actor: str, details: str
    ) -> dict:
        event = {
            "candidate_id": candidate_id,
            "event_timestamp": f"{utc_now_iso()}#{uuid.uuid4().hex[:6]}",
            "event_type": event_type,
            "actor": actor,
            "details": details,
        }
        if self._is_aws_available():
            try:
                self.tables["history"].put_item(Item=to_dynamodb_safe(event))
            except (ClientError, BotoCoreError) as exc:
                logger.warning("Could not write to History table: %s", exc)
        else:
            self._local_store["history"].append(event)
        return event

    def get_candidate_history(self, candidate_id: str) -> list:
        if self._is_aws_available():
            try:
                resp = self.tables["history"].query(
                    KeyConditionExpression=Key("candidate_id").eq(candidate_id),
                    ScanIndexForward=False,
                )
                return [from_dynamodb_safe(i) for i in resp.get("Items", [])]
            except (ClientError, BotoCoreError) as exc:
                logger.warning("Could not query History table: %s", exc)
                return []
        events = [
            h for h in self._local_store["history"] if h["candidate_id"] == candidate_id
        ]
        events.sort(key=lambda x: x.get("event_timestamp", ""), reverse=True)
        return events

    # ---- Amazon SNS Notification & Audit Operations ----
    def publish_sns_alert(
        self,
        candidate: dict,
        event_type: str,
        custom_message: str | None = None,
    ) -> dict:
        subject = (
            f"[HireFlow AI] {event_type.replace('_', ' ').title()}: "
            f"{candidate.get('name', 'Candidate')} ({candidate.get('match_score', 0)}%)"
        )[:100]

        message_body = custom_message or (
            f"HireFlow AI Recruiter Alert\n"
            f"-----------------------------------\n"
            f"Candidate: {candidate.get('name')}\n"
            f"Email: {candidate.get('email')}\n"
            f"Target Role: {candidate.get('job_title')}\n"
            f"ATS Match Score: {candidate.get('match_score')}%\n"
            f"Recommendation: {candidate.get('recommendation')}\n"
            f"Status: {candidate.get('status')}\n"
            f"Matched Skills: {', '.join(candidate.get('matched_skills', []))}\n"
            f"Timestamp: {utc_now_iso()}\n"
        )

        sns_message_id = None
        delivery_status = "SIMULATED"
        error_detail = None

        if SNS_TOPIC_ARN:
            try:
                resp = self.sns_client.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject,
                    Message=message_body,
                )
                sns_message_id = resp.get("MessageId")
                delivery_status = "SENT"
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                delivery_status = "FAILED" if not ALLOW_LOCAL_FALLBACK else "SIMULATED"
                error_detail = str(exc)
                logger.warning("SNS publish fallback/error: %s", exc)
        else:
            error_detail = "SNS_TOPIC_ARN not configured; logged locally."

        record = {
            "notification_id": f"notif-{uuid.uuid4().hex[:8]}",
            "candidate_id": candidate.get("candidate_id", ""),
            "candidate_name": candidate.get("name", "Unknown"),
            "event_type": event_type,
            "score": candidate.get("match_score", 0),
            "subject": subject,
            "message": message_body,
            "sns_message_id": sns_message_id or f"local-{uuid.uuid4().hex[:8]}",
            "delivery_status": delivery_status,
            "error_detail": error_detail or "",
            "created_at": utc_now_iso(),
        }

        if self._is_aws_available():
            try:
                self.tables["notifications"].put_item(Item=to_dynamodb_safe(record))
            except (ClientError, BotoCoreError) as exc:
                logger.warning("Could not write to Notifications table: %s", exc)
        else:
            self._local_store["notifications"].insert(0, record)

        return record

    def list_notifications(self) -> list:
        if self._is_aws_available():
            try:
                resp = self.tables["notifications"].scan()
                items = [from_dynamodb_safe(i) for i in resp.get("Items", [])]
                items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
                return items
            except (ClientError, BotoCoreError) as exc:
                logger.warning("Could not scan Notifications table: %s", exc)
                return []
        return sorted(
            self._local_store["notifications"],
            key=lambda x: x.get("created_at", ""),
            reverse=True,
        )

    # ---- AWS Diagnostics (IAM, DynamoDB, SNS, EC2) ----
    def get_aws_diagnostics(self) -> dict:
        diagnostics = {
            "region": self.region,
            "mode": "local_fallback",
            "allow_local_fallback": ALLOW_LOCAL_FALLBACK,
            "iam": {"status": "disconnected", "identity": None, "error": None},
            "dynamodb": {"status": "disconnected", "tables": {}},
            "sns": {
                "status": "not_configured" if not SNS_TOPIC_ARN else "disconnected",
                "topic_arn": SNS_TOPIC_ARN or "Not Set",
                "attributes": {},
                "error": None,
            },
            "ec2": {"running_on_ec2": False, "instance_id": None, "az": None},
            "checked_at": utc_now_iso(),
        }

        # 1. Check AWS IAM / STS Caller Identity
        try:
            identity = self.sts_client.get_caller_identity()
            diagnostics["iam"] = {
                "status": "connected",
                "account": identity.get("Account"),
                "arn": identity.get("Arn"),
                "user_id": identity.get("UserId"),
                "error": None,
            }
        except (NoCredentialsError, ClientError, BotoCoreError) as exc:
            diagnostics["iam"]["error"] = str(exc)

        # 2. Check all 4 DynamoDB Tables
        active_count = 0
        for key, table_name in TABLE_NAMES.items():
            try:
                desc = self.dynamodb_client.describe_table(TableName=table_name)["Table"]
                status = desc.get("TableStatus", "UNKNOWN")
                if status == "ACTIVE":
                    active_count += 1
                diagnostics["dynamodb"]["tables"][table_name] = {
                    "logical_role": key,
                    "status": status,
                    "item_count": desc.get("ItemCount", 0),
                    "key_schema": [
                        f"{k['AttributeName']} ({k['KeyType']})"
                        for k in desc.get("KeySchema", [])
                    ],
                }
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                diagnostics["dynamodb"]["tables"][table_name] = {
                    "logical_role": key,
                    "status": "UNAVAILABLE",
                    "error": str(exc),
                }

        if active_count == len(TABLE_NAMES):
            diagnostics["dynamodb"]["status"] = "connected"
            diagnostics["mode"] = "aws_dynamodb"
        elif active_count > 0:
            diagnostics["dynamodb"]["status"] = "partial"

        # 3. Check Amazon SNS Topic
        if SNS_TOPIC_ARN:
            try:
                attrs = self.sns_client.get_topic_attributes(TopicArn=SNS_TOPIC_ARN).get(
                    "Attributes", {}
                )
                diagnostics["sns"]["status"] = "connected"
                diagnostics["sns"]["attributes"] = {
                    "subscriptions_confirmed": attrs.get("SubscriptionsConfirmed", "0"),
                    "subscriptions_pending": attrs.get("SubscriptionsPending", "0"),
                    "display_name": attrs.get("DisplayName", ""),
                }
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                diagnostics["sns"]["error"] = str(exc)

        # 4. Check Amazon EC2 Instance Metadata Service (IMDSv2)
        try:
            token_req = urllib.request.Request(
                "http://169.254.169.254/latest/api/token",
                method="PUT",
                headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"},
            )
            with urllib.request.urlopen(token_req, timeout=0.4) as resp:
                token = resp.read().decode("utf-8")
            id_req = urllib.request.Request(
                "http://169.254.169.254/latest/meta-data/instance-id",
                headers={"X-aws-ec2-metadata-token": token},
            )
            az_req = urllib.request.Request(
                "http://169.254.169.254/latest/meta-data/placement/availability-zone",
                headers={"X-aws-ec2-metadata-token": token},
            )
            with urllib.request.urlopen(id_req, timeout=0.4) as r1:
                inst_id = r1.read().decode("utf-8")
            with urllib.request.urlopen(az_req, timeout=0.4) as r2:
                az = r2.read().decode("utf-8")
            diagnostics["ec2"] = {
                "running_on_ec2": True,
                "instance_id": inst_id,
                "az": az,
            }
        except Exception:
            diagnostics["ec2"]["running_on_ec2"] = False

        return diagnostics


aws_manager = AWSServiceManager()


# ---------------------------------------------------------------------------
# Resume Extraction, Parsing & ATS Scoring Engine
# ---------------------------------------------------------------------------
KNOWN_SKILLS = [
    "AWS", "Amazon Web Services", "DynamoDB", "SNS", "IAM", "EC2", "S3", "Lambda",
    "CloudWatch", "API Gateway", "VPC", "CloudFormation", "Terraform", "Docker",
    "Kubernetes", "Linux", "CI/CD", "GitHub Actions", "Jenkins", "Git", "Monitoring",
    "Python", "Flask", "Django", "FastAPI", "Boto3", "Java", "Spring Boot",
    "JavaScript", "TypeScript", "React", "Node.js", "HTML", "CSS", "SQL",
    "PostgreSQL", "MySQL", "MongoDB", "Redis", "GraphQL", "REST API",
    "Microservices", "Serverless", "Machine Learning", "Deep Learning", "NLP",
    "PyTorch", "TensorFlow", "Transformers", "Scikit-learn", "Pandas", "NumPy",
    "Data Engineering", "Spark", "Kafka", "Pytest", "Agile", "Scrum",
    "Security", "OAuth", "JWT", "System Design", "DevOps", "SRE",
]


def extract_text_from_upload(file_storage) -> str:
    """Extract plain text from uploaded .txt, .md, .pdf, or .docx resume files."""
    filename = (file_storage.filename or "").lower()
    raw_bytes = file_storage.read()
    if not raw_bytes:
        return ""

    if filename.endswith(".pdf"):
        if PdfReader is not None:
            try:
                reader = PdfReader(io.BytesIO(raw_bytes))
                pages = [page.extract_text() or "" for page in reader.pages]
                text = "\n".join(pages).strip()
                if text:
                    return text
            except Exception as exc:
                logger.warning("pypdf extraction failed, falling back: %s", exc)
        # Lightweight fallback for uncompressed text streams inside simple PDFs
        decoded = raw_bytes.decode("latin-1", errors="ignore")
        chunks = re.findall(r"\(([^()]{2,200})\)", decoded)
        return " ".join(chunks).strip() or decoded[:4000]

    if filename.endswith(".docx"):
        try:
            with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
                xml_bytes = zf.read("word/document.xml")
            root = ET.fromstring(xml_bytes)
            paragraphs = []
            for elem in root.iter():
                if elem.text and elem.text.strip():
                    paragraphs.append(elem.text.strip())
            return " ".join(paragraphs)
        except Exception as exc:
            logger.warning("DOCX extraction failed: %s", exc)

    return raw_bytes.decode("utf-8", errors="ignore")


def extract_candidate_name(text: str, filename: str = "") -> str:
    """Infer candidate full name from top lines or explicit labels."""
    explicit = re.search(r"(?im)^(?:name|candidate)\s*[:\-]\s*([A-Z][A-Za-z .'-]{2,50})$", text)
    if explicit:
        return explicit.group(1).strip()

    for line in text.splitlines()[:8]:
        cleaned = re.sub(r"[^A-Za-z .'-]", "", line).strip()
        words = cleaned.split()
        if 2 <= len(words) <= 4 and all(w[0].isupper() for w in words if w):
            lowered = cleaned.lower()
            if not any(
                skip in lowered
                for skip in ["resume", "curriculum", "vitae", "summary", "profile", "email", "phone"]
            ):
                return cleaned

    if filename:
        stem = os.path.splitext(filename)[0]
        stem = re.sub(r"[_-]+", " ", stem).strip()
        stem = re.sub(r"\b(resume|cv|final|updated)\b", "", stem, flags=re.I).strip()
        if stem:
            return stem.title()
    return "Unnamed Candidate"


def extract_skills(text: str, extra_vocab: list[str] | None = None) -> list[str]:
    """Detect technical and domain skills from resume text using boundary matching."""
    vocab = list(dict.fromkeys(KNOWN_SKILLS + (extra_vocab or [])))
    found = []
    lower_text = text.lower()
    for skill in vocab:
        escaped = re.escape(skill.lower())
        pattern = rf"(?<![a-z0-9]){escaped}(?![a-z0-9])"
        if re.search(pattern, lower_text):
            canonical = "AWS" if skill.lower() == "amazon web services" else skill
            if canonical not in found:
                found.append(canonical)
    return found


def parse_and_score_resume(
    resume_text: str,
    job: dict,
    filename: str = "pasted_resume.txt",
    override_name: str = "",
) -> dict:
    """Parse resume fields, compute SHA-256 hash, and score against a Job role."""
    clean_text = re.sub(r"\s+\n", "\n", resume_text).strip()
    doc_hash = hashlib.sha256(clean_text.encode("utf-8", errors="ignore")).hexdigest()

    name = override_name.strip() or extract_candidate_name(clean_text, filename)

    email_match = re.search(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", clean_text)
    email = email_match.group(0) if email_match else "not-provided@example.com"

    phone_match = re.search(
        r"(?:\+?\d{1,3}[\s.-]?)?(?:\(?\d{3}\)?[\s.-]?)\d{3}[\s.-]?\d{4}", clean_text
    )
    phone = phone_match.group(0).strip() if phone_match else "Not Provided"

    location_match = re.search(
        r"(?im)(?:location|address|city)\s*[:\-]\s*([A-Za-z ,.-]{3,40})", clean_text
    )
    location = location_match.group(1).strip() if location_match else "Remote / Unspecified"

    exp_matches = re.findall(r"(\d{1,2})\+?\s*(?:years|yrs)\b", clean_text, flags=re.I)
    if exp_matches:
        experience_years = min(max(int(x) for x in exp_matches), 35)
    else:
        years_found = [int(y) for y in re.findall(r"\b(20[0-2]\d)\b", clean_text)]
        if len(years_found) >= 2:
            experience_years = max(1, min(max(years_found) - min(years_found), 30))
        else:
            experience_years = 1

    edu_match = re.search(
        r"(?i)\b(Ph\.?D\.?|M\.?S\.?|M\.?Tech|MBA|B\.?S\.?|B\.?Tech|B\.?E\.?|Bachelor(?:'s)?|Master(?:'s)?)(?:\s+(?:in|of)\s+[A-Za-z &]{2,40})?",
        clean_text,
    )
    education = edu_match.group(0).strip() if edu_match else "Not Specified"

    required_skills = job.get("required_skills", [])
    preferred_skills = job.get("preferred_skills", [])
    min_exp = max(1, int(job.get("min_experience", 1)))

    all_skills = extract_skills(clean_text, required_skills + preferred_skills)
    all_skills_lower = {s.lower() for s in all_skills}

    matched_required = [s for s in required_skills if s.lower() in all_skills_lower]
    missing_skills = [s for s in required_skills if s.lower() not in all_skills_lower]
    matched_preferred = [s for s in preferred_skills if s.lower() in all_skills_lower]
    extra_skills = [
        s
        for s in all_skills
        if s.lower() not in {r.lower() for r in required_skills}
        and s.lower() not in {p.lower() for p in preferred_skills}
    ]

    req_score = (
        (len(matched_required) / len(required_skills)) * 60 if required_skills else 60
    )
    pref_score = (
        (len(matched_preferred) / len(preferred_skills)) * 20
        if preferred_skills
        else 15
    )
    exp_ratio = min(experience_years / min_exp, 1.0)
    exp_score = exp_ratio * 15
    completeness_score = (
        (2 if email_match else 0)
        + (1.5 if phone_match else 0)
        + (1.5 if edu_match else 0)
    )

    match_score = round(min(100, req_score + pref_score + exp_score + completeness_score))

    if match_score >= 80:
        recommendation = "Strong Fit - Fast Track"
    elif match_score >= 65:
        recommendation = "Good Fit - Review"
    elif match_score >= 45:
        recommendation = "Partial Fit - Hold"
    else:
        recommendation = "Low Fit"

    missing_note = (
        f" Missing required skills: {', '.join(missing_skills)}."
        if missing_skills
        else " Meets all core skill requirements."
    )
    ai_summary = (
        f"{name} has ~{experience_years} year(s) of experience and matched "
        f"{len(matched_required)}/{len(required_skills)} required skills "
        f"({match_score}% overall) for {job.get('title')}.{missing_note}"
    )

    now = utc_now_iso()
    return {
        "candidate_id": f"cand-{uuid.uuid4().hex[:8]}",
        "name": name,
        "email": email,
        "phone": phone,
        "location": location,
        "experience_years": experience_years,
        "education": education,
        "job_id": job.get("job_id"),
        "job_title": job.get("title"),
        "match_score": match_score,
        "matched_skills": list(dict.fromkeys(matched_required + matched_preferred)),
        "missing_skills": missing_skills,
        "extra_skills": extra_skills[:12],
        "all_skills": all_skills,
        "status": "New",
        "recommendation": recommendation,
        "ai_summary": ai_summary,
        "recruiter_notes": "",
        "filename": filename,
        "document_hash": doc_hash,
        "resume_excerpt": clean_text[:600],
        "created_at": now,
        "updated_at": now,
    }


# ---------------------------------------------------------------------------
# Intelligent Recruiter Chatbot Engine
# ---------------------------------------------------------------------------
def answer_recruiter_query(query: str) -> dict:
    """Analyze recruiter natural-language questions against live candidate & job data."""
    q = query.strip()
    ql = q.lower()
    candidates = aws_manager.list_candidates()
    jobs = aws_manager.list_jobs()
    notifications = aws_manager.list_notifications()

    if not candidates:
        return {
            "reply": "No candidate resumes have been screened yet. Upload a resume on the Screening page to get started!",
            "matched_candidates": [],
            "suggested_prompts": [
                "Show active job roles",
                "How does AWS SNS alerting work?",
            ],
        }

    # 1. Candidate History / Specific Person Lookup
    for cand in candidates:
        cand_name = cand.get("name", "").lower()
        first_name = cand_name.split()[0] if cand_name else ""
        if cand_name in ql or (len(first_name) > 2 and re.search(rf"\b{re.escape(first_name)}\b", ql)):
            history = aws_manager.get_candidate_history(cand["candidate_id"])
            history_lines = "\n".join(
                f"- {h.get('event_timestamp', '')[:19].replace('T', ' ')} [{h.get('event_type')}]: {h.get('details')}"
                for h in history[:5]
            ) or "- No historical events recorded yet."
            reply = (
                f"**{cand['name']}** — {cand['match_score']}% match for **{cand.get('job_title')}** "
                f"(Status: **{cand.get('status')}**)\n\n"
                f"• Experience: {cand.get('experience_years')} yrs | Education: {cand.get('education')}\n"
                f"• Matched Skills: {', '.join(cand.get('matched_skills', [])) or 'None'}\n"
                f"• Missing Skills: {', '.join(cand.get('missing_skills', [])) or 'None'}\n\n"
                f"**Centralized Candidate History:**\n{history_lines}"
            )
            return {
                "reply": reply,
                "matched_candidates": [cand],
                "suggested_prompts": [
                    "Compare top 2 candidates",
                    "Show all shortlisted candidates",
                ],
            }

    # 2. Compare Top Candidates
    if "compare" in ql:
        ranked = sorted(candidates, key=lambda x: x.get("match_score", 0), reverse=True)[:2]
        if len(ranked) >= 2:
            c1, c2 = ranked[0], ranked[1]
            reply = (
                f"**Side-by-Side Comparison of Top 2 Candidates:**\n\n"
                f"1. **{c1['name']}** ({c1['match_score']}% — {c1['job_title']})\n"
                f"   • Status: {c1['status']} | Exp: {c1['experience_years']} yrs\n"
                f"   • Skills: {', '.join(c1.get('all_skills', [])[:8])}\n\n"
                f"2. **{c2['name']}** ({c2['match_score']}% — {c2['job_title']})\n"
                f"   • Status: {c2['status']} | Exp: {c2['experience_years']} yrs\n"
                f"   • Skills: {', '.join(c2.get('all_skills', [])[:8])}"
            )
            return {
                "reply": reply,
                "matched_candidates": ranked,
                "suggested_prompts": [
                    f"Summarize history for {c1['name']}",
                    "What skills are missing most?",
                ],
            }

    # 3. Filter by Status (shortlisted, interviewing, offered, rejected, new)
    for st in VALID_STATUSES:
        if st.lower() in ql:
            filtered = [c for c in candidates if c.get("status", "").lower() == st.lower()]
            filtered.sort(key=lambda x: x.get("match_score", 0), reverse=True)
            if not filtered:
                reply = f"There are currently **0 candidates** with status **{st}**."
            else:
                lines = "\n".join(
                    f"• **{c['name']}** — {c['match_score']}% ({c['job_title']})"
                    for c in filtered[:8]
                )
                reply = f"Found **{len(filtered)} candidate(s)** in **{st}** stage:\n\n{lines}"
            return {
                "reply": reply,
                "matched_candidates": filtered[:5],
                "suggested_prompts": ["Who are the top 3 candidates?", "Pipeline summary"],
            }

    # 4. Missing Skills / Talent Gap Analysis
    if "missing" in ql or "gap" in ql:
        gap_counter = Counter()
        for c in candidates:
            for sk in c.get("missing_skills", []):
                gap_counter[sk] += 1
        if not gap_counter:
            reply = "Great news — current candidates cover all required skills for their target roles!"
        else:
            gaps = "\n".join(
                f"• **{skill}**: missing in {count} candidate(s)"
                for skill, count in gap_counter.most_common(6)
            )
            reply = f"**Most Common Skill Gaps Across Applicants:**\n\n{gaps}"
        return {
            "reply": reply,
            "matched_candidates": [],
            "suggested_prompts": ["Who are the top 3 candidates?", "Show AWS candidates"],
        }

    # 5. Skill Search (e.g., "who knows python and dynamodb")
    queried_skills = extract_skills(q)
    if queried_skills and any(
        kw in ql for kw in ["know", "skill", "with", "find", "who", "show", "filter", "have"]
    ):
        matched = []
        for c in candidates:
            c_skills = {s.lower() for s in c.get("all_skills", [])}
            if all(sk.lower() in c_skills for sk in queried_skills):
                matched.append(c)
        matched.sort(key=lambda x: x.get("match_score", 0), reverse=True)
        skill_label = ", ".join(queried_skills)
        if not matched:
            reply = f"No candidates matched all of: **{skill_label}**."
        else:
            lines = "\n".join(
                f"• **{c['name']}** — {c['match_score']}% ({c['job_title']}, {c['status']})"
                for c in matched[:8]
            )
            reply = f"Found **{len(matched)} candidate(s)** with **{skill_label}**:\n\n{lines}"
        return {
            "reply": reply,
            "matched_candidates": matched[:5],
            "suggested_prompts": ["Compare top 2 candidates", "What skills are missing most?"],
        }

    # 6. Top Candidates / Ranking (optionally filtered by job title)
    if any(kw in ql for kw in ["top", "best", "highest", "rank", "strongest"]):
        target_job = next(
            (j for j in jobs if any(w in ql for w in j["title"].lower().split() if len(w) > 3)),
            None,
        )
        pool = (
            [c for c in candidates if c.get("job_id") == target_job["job_id"]]
            if target_job
            else candidates
        )
        ranked = sorted(pool, key=lambda x: x.get("match_score", 0), reverse=True)[:5]
        header = (
            f"Top candidates for **{target_job['title']}**:"
            if target_job
            else "Top ranked candidates across all open roles:"
        )
        lines = "\n".join(
            f"{idx}. **{c['name']}** — **{c['match_score']}%** ({c['job_title']} | {c['status']})"
            for idx, c in enumerate(ranked, start=1)
        )
        return {
            "reply": f"{header}\n\n{lines}",
            "matched_candidates": ranked,
            "suggested_prompts": [
                "Compare top 2 candidates",
                f"Summarize history for {ranked[0]['name']}" if ranked else "Pipeline summary",
            ],
        }

    # 7. Pipeline / SNS / General Analytics Summary
    avg_score = round(sum(c.get("match_score", 0) for c in candidates) / len(candidates), 1)
    status_counts = Counter(c.get("status", "New") for c in candidates)
    status_summary = ", ".join(f"{k}: {v}" for k, v in status_counts.items())
    top_cand = max(candidates, key=lambda x: x.get("match_score", 0))

    reply = (
        f"**HireFlow AI Pipeline Snapshot ({aws_manager.active_mode.replace('_', ' ').title()}):**\n\n"
        f"• Total Screened Resumes: **{len(candidates)}** across **{len(jobs)}** open roles\n"
        f"• Average ATS Match Score: **{avg_score}%**\n"
        f"• Pipeline Breakdown: {status_summary}\n"
        f"• Highest Scoring Candidate: **{top_cand['name']}** ({top_cand['match_score']}%)\n"
        f"• Amazon SNS Alerts Logged: **{len(notifications)}**\n\n"
        f"Try asking: *\"Who are the top 3 candidates?\"*, *\"Find candidates with Python and AWS\"*, "
        f"or *\"Summarize history for {top_cand['name']}\"*"
    )
    return {
        "reply": reply,
        "matched_candidates": [top_cand],
        "suggested_prompts": [
            "Who are the top 3 candidates?",
            "Find candidates with Python and AWS",
            "Show shortlisted candidates",
            "What skills are missing most?",
        ],
    }


# ---------------------------------------------------------------------------
# Web Page Routes (All HTML Templates inside templates/)
# ---------------------------------------------------------------------------
@app.route("/")
def index_page():
    return render_template("index.html")


@app.route("/dashboard")
def dashboard_page():
    return render_template("dashboard.html")


@app.route("/chatbot")
def chatbot_page():
    return render_template("chatbot.html")


@app.route("/aws-status")
def aws_status_page():
    return render_template("aws_status.html")


# ---------------------------------------------------------------------------
# Health & AWS Diagnostics APIs
# ---------------------------------------------------------------------------
@app.route("/health")
def health_check():
    """Lightweight health check endpoint for Amazon EC2 / ALB target groups."""
    return jsonify(
        {
            "status": "healthy",
            "service": "HireFlow AI",
            "timestamp": utc_now_iso(),
        }
    )


@app.route("/api/aws-status", methods=["GET"])
def api_aws_status():
    return jsonify(aws_manager.get_aws_diagnostics())


# ---------------------------------------------------------------------------
# Jobs APIs
# ---------------------------------------------------------------------------
@app.route("/api/jobs", methods=["GET"])
def api_list_jobs():
    jobs = aws_manager.list_jobs()
    return jsonify({"jobs": jobs, "mode": aws_manager.active_mode})


@app.route("/api/jobs", methods=["POST"])
def api_create_job():
    data = request.get_json(silent=True) or {}
    title = (data.get("title") or "").strip()
    if not title:
        return jsonify({"error": "Job title is required."}), 400

    req_skills = data.get("required_skills") or []
    if isinstance(req_skills, str):
        req_skills = [s.strip() for s in req_skills.split(",") if s.strip()]

    pref_skills = data.get("preferred_skills") or []
    if isinstance(pref_skills, str):
        pref_skills = [s.strip() for s in pref_skills.split(",") if s.strip()]

    job = {
        "job_id": f"job-{uuid.uuid4().hex[:8]}",
        "title": title,
        "department": (data.get("department") or "Engineering").strip(),
        "location": (data.get("location") or "Remote").strip(),
        "min_experience": int(data.get("min_experience") or 2),
        "required_skills": req_skills,
        "preferred_skills": pref_skills,
        "description": (data.get("description") or "").strip(),
        "created_at": utc_now_iso(),
    }
    saved = aws_manager.create_job(job)
    return jsonify({"job": saved, "mode": aws_manager.active_mode}), 201


# ---------------------------------------------------------------------------
# Resume Screening & Candidate History APIs
# ---------------------------------------------------------------------------
@app.route("/api/screen", methods=["POST"])
def api_screen_resume():
    if request.content_type and "multipart/form-data" in request.content_type:
        job_id = request.form.get("job_id", "").strip()
        override_name = request.form.get("candidate_name", "").strip()
        pasted_text = request.form.get("resume_text", "").strip()
        uploaded_file = request.files.get("resume_file")
        filename = uploaded_file.filename if uploaded_file and uploaded_file.filename else "pasted_resume.txt"
        resume_text = extract_text_from_upload(uploaded_file) if uploaded_file and uploaded_file.filename else pasted_text
    else:
        data = request.get_json(silent=True) or {}
        job_id = (data.get("job_id") or "").strip()
        override_name = (data.get("candidate_name") or "").strip()
        resume_text = (data.get("resume_text") or "").strip()
        filename = (data.get("filename") or "pasted_resume.txt").strip()

    if not resume_text or len(resume_text) < 20:
        return jsonify(
            {"error": "Please upload a valid resume file or paste at least 20 characters of resume text."}
        ), 400

    jobs = aws_manager.list_jobs()
    job = next((j for j in jobs if j["job_id"] == job_id), None) or (jobs[0] if jobs else DEFAULT_JOBS[0])

    candidate = parse_and_score_resume(
        resume_text=resume_text,
        job=job,
        filename=filename,
        override_name=override_name,
    )
    aws_manager.save_candidate(candidate)

    aws_manager.add_history_event(
        candidate_id=candidate["candidate_id"],
        event_type="RESUME_SCREENED",
        actor="HireFlow AI Engine",
        details=(
            f"Uploaded '{filename}' (SHA-256: {candidate['document_hash'][:12]}...) and scored "
            f"{candidate['match_score']}% against {job['title']}."
        ),
    )

    sns_record = None
    if candidate["match_score"] >= SNS_SCORE_THRESHOLD:
        sns_record = aws_manager.publish_sns_alert(candidate, event_type="HIGH_SCORE_MATCH")
        aws_manager.add_history_event(
            candidate_id=candidate["candidate_id"],
            event_type="SNS_ALERT_SENT",
            actor="Amazon SNS",
            details=(
                f"Alert dispatched (status: {sns_record['delivery_status']}) because score "
                f"{candidate['match_score']}% >= {SNS_SCORE_THRESHOLD}% threshold."
            ),
        )

    return jsonify(
        {
            "candidate": candidate,
            "sns_alert": sns_record,
            "sns_threshold": SNS_SCORE_THRESHOLD,
            "mode": aws_manager.active_mode,
        }
    ), 201


@app.route("/api/candidates", methods=["GET"])
def api_list_candidates():
    candidates = aws_manager.list_candidates()
    status_filter = request.args.get("status", "").strip()
    job_filter = request.args.get("job_id", "").strip()
    search = request.args.get("q", "").strip().lower()
    try:
        min_score = int(request.args.get("min_score", "0") or 0)
    except ValueError:
        min_score = 0

    filtered = []
    for c in candidates:
        if status_filter and c.get("status", "").lower() != status_filter.lower():
            continue
        if job_filter and c.get("job_id") != job_filter:
            continue
        if c.get("match_score", 0) < min_score:
            continue
        if search:
            haystack = " ".join(
                [
                    c.get("name", ""),
                    c.get("email", ""),
                    c.get("job_title", ""),
                    " ".join(c.get("all_skills", [])),
                ]
            ).lower()
            if search not in haystack:
                continue
        filtered.append(c)

    return jsonify({"candidates": filtered, "mode": aws_manager.active_mode})


@app.route("/api/candidates/<candidate_id>", methods=["GET"])
def api_get_candidate(candidate_id):
    cand = aws_manager.get_candidate(candidate_id)
    if not cand:
        return jsonify({"error": "Candidate not found."}), 404
    history = aws_manager.get_candidate_history(candidate_id)
    return jsonify(
        {"candidate": cand, "history": history, "mode": aws_manager.active_mode}
    )


@app.route("/api/candidates/<candidate_id>", methods=["PATCH"])
def api_update_candidate(candidate_id):
    data = request.get_json(silent=True) or {}
    status = data.get("status")
    notes = data.get("recruiter_notes")

    if status and status not in VALID_STATUSES:
        return jsonify({"error": f"Invalid status. Choose from {VALID_STATUSES}."}), 400

    existing = aws_manager.get_candidate(candidate_id)
    if not existing:
        return jsonify({"error": "Candidate not found."}), 404

    updated = aws_manager.update_candidate(candidate_id, status=status, notes=notes)

    details_parts = []
    if status and status != existing.get("status"):
        details_parts.append(f"Status changed from {existing.get('status')} to {status}.")
    if notes is not None and notes != existing.get("recruiter_notes"):
        details_parts.append(f"Recruiter note updated: {notes[:160]}")
    if details_parts:
        aws_manager.add_history_event(
            candidate_id=candidate_id,
            event_type="STATUS_UPDATED",
            actor="Recruiter",
            details=" ".join(details_parts),
        )

    sns_record = None
    if status in ("Shortlisted", "Interviewing", "Offered") and status != existing.get("status"):
        sns_record = aws_manager.publish_sns_alert(
            updated,
            event_type=f"CANDIDATE_{status.upper()}",
        )

    history = aws_manager.get_candidate_history(candidate_id)
    return jsonify(
        {
            "candidate": updated,
            "history": history,
            "sns_alert": sns_record,
            "mode": aws_manager.active_mode,
        }
    )


@app.route("/api/candidates/<candidate_id>", methods=["DELETE"])
def api_delete_candidate(candidate_id):
    deleted = aws_manager.delete_candidate(candidate_id)
    if not deleted:
        return jsonify({"error": "Candidate not found."}), 404
    return jsonify({"deleted": True, "candidate_id": candidate_id})


@app.route("/api/candidates/<candidate_id>/notify", methods=["POST"])
def api_notify_candidate(candidate_id):
    cand = aws_manager.get_candidate(candidate_id)
    if not cand:
        return jsonify({"error": "Candidate not found."}), 404
    data = request.get_json(silent=True) or {}
    custom_message = data.get("message")
    sns_record = aws_manager.publish_sns_alert(
        cand, event_type="MANUAL_RECRUITER_ALERT", custom_message=custom_message
    )
    aws_manager.add_history_event(
        candidate_id=candidate_id,
        event_type="SNS_ALERT_SENT",
        actor="Recruiter",
        details=f"Manual SNS alert triggered (Status: {sns_record['delivery_status']}).",
    )
    return jsonify({"notification": sns_record, "mode": aws_manager.active_mode})


# ---------------------------------------------------------------------------
# Analytics, Notifications & Recruiter Chatbot APIs
# ---------------------------------------------------------------------------
@app.route("/api/analytics", methods=["GET"])
def api_analytics():
    candidates = aws_manager.list_candidates()
    jobs = aws_manager.list_jobs()
    notifications = aws_manager.list_notifications()

    total = len(candidates)
    avg_score = round(sum(c.get("match_score", 0) for c in candidates) / total, 1) if total else 0
    shortlisted = sum(
        1 for c in candidates if c.get("status") in ("Shortlisted", "Interviewing", "Offered")
    )

    status_counts = {st: 0 for st in VALID_STATUSES}
    score_buckets = {"90-100": 0, "75-89": 0, "50-74": 0, "0-49": 0}
    skill_counter = Counter()
    missing_counter = Counter()

    for c in candidates:
        st = c.get("status", "New")
        status_counts[st] = status_counts.get(st, 0) + 1
        sc = c.get("match_score", 0)
        if sc >= 90:
            score_buckets["90-100"] += 1
        elif sc >= 75:
            score_buckets["75-89"] += 1
        elif sc >= 50:
            score_buckets["50-74"] += 1
        else:
            score_buckets["0-49"] += 1

        for sk in c.get("all_skills", []):
            skill_counter[sk] += 1
        for mk in c.get("missing_skills", []):
            missing_counter[mk] += 1

    return jsonify(
        {
            "mode": aws_manager.active_mode,
            "kpis": {
                "total_candidates": total,
                "shortlisted_pipeline": shortlisted,
                "average_score": avg_score,
                "active_jobs": len(jobs),
                "notifications_sent": len(notifications),
            },
            "status_counts": status_counts,
            "score_buckets": score_buckets,
            "top_skills": [
                {"skill": k, "count": v} for k, v in skill_counter.most_common(8)
            ],
            "missing_skills": [
                {"skill": k, "count": v} for k, v in missing_counter.most_common(6)
            ],
            "recent_notifications": notifications[:5],
        }
    )


@app.route("/api/notifications", methods=["GET"])
def api_notifications():
    return jsonify(
        {
            "notifications": aws_manager.list_notifications(),
            "mode": aws_manager.active_mode,
        }
    )


@app.route("/api/chat", methods=["POST"])
def api_chat():
    data = request.get_json(silent=True) or {}
    message = (data.get("message") or "").strip()
    if not message:
        return jsonify({"error": "Message cannot be empty."}), 400
    response = answer_recruiter_query(message)
    response["mode"] = aws_manager.active_mode
    return jsonify(response)


# ---------------------------------------------------------------------------
# Entrypoint (Local Development & Amazon EC2)
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    debug = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    logger.info("Starting HireFlow AI on 0.0.0.0:%s (AWS Region: %s)", port, AWS_REGION)
    app.run(host="0.0.0.0", port=port, debug=debug)
