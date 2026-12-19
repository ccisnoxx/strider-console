"""发布接口只允许选取制品编号和部署编号，实际配置来自部署层。"""

from flask import Blueprint, g, request

from strider_console.api.access import body_object, engine
from strider_console.services import access, nodes, projects
from strider_console.services.publications import ID
from strider_console.services.releases import describe, impact, publish

api = Blueprint("releases", __name__)


def _submit(action, **target):
    body = body_object()
    if body is None:
        return {"error": "invalid_request"}, 400
    db = engine()
    if action == "deployment.activate":
        # 等待共享存储的并发切换后，不能沿用入口查目标时建立的旧快照。
        db = db.execution_options(isolation_level="READ COMMITTED")
    with db.begin() as conn:
        return publish(conn, g.operator, action, body, **target)


@api.post("/projects/<project_id>/releases")
def register(project_id):
    return _submit("release.create", project_id=project_id)


@api.post("/deployments")
def deploy():
    return _submit("deployment.create")


@api.post("/deployments/<deployment_id>/activate")
def activate(deployment_id):
    return _submit("deployment.activate", deployment_id=deployment_id)


@api.get("/deployments/<deployment_id>")
def readiness(deployment_id):
    with engine().begin() as conn:
        return describe(conn, g.operator, deployment_id)


@api.get("/deployments/<deployment_id>/impact", endpoint="impact")
def deployment_impact(deployment_id):
    if request.args:
        return {"error": "invalid_query"}, 400
    with engine().begin() as conn:
        data = impact(conn, g.operator, deployment_id)
    return data, 200, {"Cache-Control": "private, no-store"}


@api.get("/projects")
def index():
    if request.args:
        return {"error": "invalid_query"}, 400
    with engine().begin() as conn:
        return {"projects": access.visible_projects(conn, g.operator)}


@api.get("/projects/<project_id>", defaults={"catalog": False})
@api.get("/projects/<project_id>/artifacts", defaults={"catalog": True})
def project_view(project_id, catalog):
    args = request.args
    if (
        set(args) != {"environment"}
        or len(args.getlist("environment")) != 1
        or not access.VALID_NAME.fullmatch(project_id)
        or not access.VALID_NAME.fullmatch(args["environment"])
    ):
        return {"error": "invalid_query"}, 400
    with engine().begin() as conn:
        return projects.view(conn, g.operator, project_id, args["environment"], catalog=catalog)


@api.get("/deployments/<deployment_id>/nodes")
def pool(deployment_id):
    with engine().begin() as conn:
        return nodes.manage(conn, g.operator, deployment_id, "list")


@api.post("/deployments/<deployment_id>/nodes/<node_id>/<any(register,drain,resume):operation>")
def node_action(deployment_id, node_id, operation):
    if not ID.fullmatch(node_id) or request.args or body_object() != {}:
        return {"error": "invalid_request"}, 400
    with engine().execution_options(isolation_level="READ COMMITTED").begin() as conn:
        return nodes.manage(conn, g.operator, deployment_id, operation, node_id)
