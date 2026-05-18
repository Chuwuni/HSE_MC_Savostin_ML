import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "supersetsecretkey123")

SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"

WTF_CSRF_ENABLED = False
FEATURE_FLAGS = {"ENABLE_TEMPLATE_PROCESSING": True}
