"""Admin panel setup module."""

from typing import ClassVar

from fastapi import FastAPI
from sqladmin import Admin, BaseView, expose
from starlette.responses import HTMLResponse, JSONResponse

from app.admin.auth import ADMIN_SESSION_SECONDS, AdminAuth
from app.admin.backup import BackupView
from app.admin.cluster_map import ClusterMapView
from app.admin.credit_balance import CreditBalanceAdmin
from app.admin.credit_transaction import CreditTransactionAdmin
from app.admin.dashboard import DashboardView
from app.admin.email_template import EmailTemplateAdmin
from app.admin.purchase_order import PurchaseOrderAdmin
from app.admin.push_template import PushTemplateAdmin
from app.admin.views import (
    AcceptFailureAdmin,
    AppConfigAdmin,
    LegacyCreditAdmin,
    PairedDeviceAdmin,
    RefreshTokenAdmin,
    RideAdmin,
    SearchFiltersAdmin,
    SearchStatusAdmin,
    UserAdmin,
)
from app.config import settings
from app.database import engine

# Exact version + SRI: the CDN cannot swap the JS that runs with an admin session.
# To upgrade, take the file hashes from
# https://data.jsdelivr.com/v1/packages/npm/swagger-ui-dist@<version>?structure=flat
SWAGGER_UI_CDN = "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5.36.0"
SWAGGER_UI_CSS_SRI = "sha256-frn1oSXkvJs/C3GGm2bRo9fFAfly9T1E75HCrmxb2l4="
SWAGGER_UI_JS_SRI = "sha256-sWTFoiU15A2uCMACcWdKZ+Q37BlQmMVfzt+P+sesPIg="


class ApiDocsView(BaseView):
    """Swagger UI served inside admin panel with auth."""

    name = "API Docs"
    icon = "fa-solid fa-book"

    # Set by setup_admin() to reference the main FastAPI app
    _fastapi_app: ClassVar[FastAPI | None] = None

    @expose("/api-docs", methods=["GET"])
    async def api_docs(self, request):
        return HTMLResponse(
            f"""
            <!DOCTYPE html>
            <html>
            <head>
                <title>Skeddy API Docs</title>
                <link rel="stylesheet" href="{SWAGGER_UI_CDN}/swagger-ui.css"
                    integrity="{SWAGGER_UI_CSS_SRI}" crossorigin="anonymous">
            </head>
            <body>
                <div id="swagger-ui"></div>
                <script src="{SWAGGER_UI_CDN}/swagger-ui-bundle.js"
                    integrity="{SWAGGER_UI_JS_SRI}" crossorigin="anonymous"></script>
                <script>
                SwaggerUIBundle({{
                    url: "/admin/api-openapi",
                    dom_id: "#swagger-ui",
                    presets: [
                        SwaggerUIBundle.presets.apis,
                        SwaggerUIBundle.SwaggerUIStandalonePreset
                    ],
                    layout: "BaseLayout"
                }});
                </script>
            </body>
            </html>
            """
        )

    @expose("/api-openapi", methods=["GET"])
    async def api_openapi(self, request):
        assert ApiDocsView._fastapi_app is not None
        return JSONResponse(content=ApiDocsView._fastapi_app.openapi())


def setup_admin(app):
    """Initialize and configure the admin panel.

    Args:
        app: FastAPI application instance

    Returns:
        Admin: Configured admin instance
    """
    # Same cookie policy as the app SessionMiddleware (sqladmin defaults to 14 days, no Secure).
    authentication_backend = AdminAuth(
        secret_key=settings.ADMIN_SECRET_KEY,
        max_age=ADMIN_SESSION_SECONDS,
        https_only=settings.ENVIRONMENT != "dev",
        same_site="lax",
    )
    admin = Admin(
        app=app,
        engine=engine,
        authentication_backend=authentication_backend,
        templates_dir="app/admin/templates",
        title=f"Skeddy Admin v{settings.APP_VERSION}",
    )

    # Store app reference for ApiDocsView to generate OpenAPI schema
    ApiDocsView._fastapi_app = app

    # Register Dashboard and all ModelAdmin views
    admin.add_view(DashboardView)
    admin.add_view(ClusterMapView)
    admin.add_view(ApiDocsView)
    admin.add_view(UserAdmin)
    admin.add_view(PairedDeviceAdmin)
    admin.add_view(SearchFiltersAdmin)
    admin.add_view(SearchStatusAdmin)
    admin.add_view(RideAdmin)
    admin.add_view(AcceptFailureAdmin)
    admin.add_view(RefreshTokenAdmin)
    admin.add_view(AppConfigAdmin)
    admin.add_view(CreditBalanceAdmin)
    admin.add_view(CreditTransactionAdmin)
    admin.add_view(PurchaseOrderAdmin)
    admin.add_view(PushTemplateAdmin)
    admin.add_view(EmailTemplateAdmin)
    admin.add_view(LegacyCreditAdmin)
    admin.add_view(BackupView)

    return admin
