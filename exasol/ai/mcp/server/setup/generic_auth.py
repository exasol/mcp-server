"""
This module restores the FastMCP v2 mechanism of configuring OAuth2 providers through
environment variables. The provider to use is selected by setting FASTMCP_SERVER_AUTH
to the fully qualified class name of the desired provider.

For FastMCP's generic providers (JWTVerifier, IntrospectionTokenVerifier, OAuthProxy,
RemoteAuthProvider) the env vars are prefixed with EXA_AUTH_ and the provider name
must use the exa.<module>.<Class> convention.

For any other importable AuthProvider subclass (FastMCP built-ins and future providers),
this module dynamically inspects the constructor type annotations to determine the
expected parameters and their types. The env var prefix is derived from the class name
as FASTMCP_SERVER_AUTH_<CLASSNAME>_. For the five providers that were previously
hardcoded, the old FastMCP v2 prefix names are also accepted for backward compatibility.
"""

import csv
import importlib
import inspect
import logging
import os
import sys
import types as _types
from collections.abc import Callable
from dataclasses import dataclass
from functools import cache
from io import StringIO
from typing import (
    Any,
    ForwardRef,
    Literal,
    Union,
    get_args,
    get_origin,
    get_type_hints,
)

from fastmcp.server.auth import (
    AuthProvider,
    OAuthProxy,
    RemoteAuthProvider,
)
from fastmcp.server.auth.auth import TokenVerifier
from fastmcp.server.auth.providers.introspection import IntrospectionTokenVerifier
from fastmcp.server.auth.providers.jwt import JWTVerifier

ENV_PROVIDER_TYPE = "FASTMCP_SERVER_AUTH"
ENV_STORAGE_BACKEND = "EXA_MCP_OAUTH_STORAGE_BACKEND"
ENV_DYNAMODB_TABLE_NAME = "EXA_MCP_OAUTH_DYNAMODB_TABLE_NAME"
ENV_DYNAMODB_REGION_NAME = "EXA_MCP_OAUTH_DYNAMODB_REGION_NAME"
ENV_DYNAMODB_ENDPOINT_URL = "EXA_MCP_OAUTH_DYNAMODB_ENDPOINT_URL"
ENV_DYNAMODB_AWS_ACCESS_KEY_ID = "EXA_MCP_OAUTH_DYNAMODB_AWS_ACCESS_KEY_ID"  # nosec
ENV_DYNAMODB_AWS_SECRET_ACCESS_KEY = (
    "EXA_MCP_OAUTH_DYNAMODB_AWS_SECRET_ACCESS_KEY"  # nosec
)
ENV_DYNAMODB_AWS_SESSION_TOKEN = "EXA_MCP_OAUTH_DYNAMODB_AWS_SESSION_TOKEN"  # nosec
ENV_REDIS_URL = "EXA_MCP_OAUTH_REDIS_URL"
ENV_REDIS_HOST = "EXA_MCP_OAUTH_REDIS_HOST"
ENV_REDIS_PORT = "EXA_MCP_OAUTH_REDIS_PORT"
ENV_REDIS_DB = "EXA_MCP_OAUTH_REDIS_DB"
ENV_REDIS_PASSWORD = "EXA_MCP_OAUTH_REDIS_PASSWORD"  # nosec
ENV_MONGODB_URL = "EXA_MCP_OAUTH_MONGODB_URL"
ENV_MONGODB_DB_NAME = "EXA_MCP_OAUTH_MONGODB_DB_NAME"
_EXA_ENV_PREFIX = "EXA_AUTH_"
# The documented name of OAuthProxy, based on its public import path. Since FastMCP 3,
# the class is defined in a submodule, and exa_provider_name returns another name.
_OAUTH_PROXY_NAME = "exa.fastmcp.server.auth.oauth_proxy.OAuthProxy"
_SKIP_PARAMS = frozenset({"client_storage"})
_SKIP_KINDS = frozenset(
    {inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD}
)
logger = logging.getLogger(__name__)


class AuthConfigError(RuntimeError):
    """
    Raised when the selected auth provider cannot be created, e.g. its name is
    wrong, or a parameter is missing, invalid, or set under both its current and its
    legacy env var name, to different values. Deliberately not a ``ValueError``,
    which ``get_token_verifier`` takes for insufficient parameters of one verifier
    type, moving on to the next one.
    """


def _convert_env(param: "AuthParameter", env_name: str) -> Any:
    try:
        return param.conv(os.environ[env_name])
    except ValueError:
        # The value may be a secret. It is not shown, neither here nor in the
        # converter's error, which is therefore not chained.
        raise AuthConfigError(f"Invalid value of {env_name}.") from None


def str_to_list(s) -> list[str]:
    s = s.replace("\n", " ")
    reader = csv.reader(StringIO(s), skipinitialspace=True)
    # An empty string yields no rows at all.
    fields = next(reader, [])
    return [fld.strip() for fld in fields if fld.strip()]


def str_to_str(s: str) -> str:
    """
    Converts a scalar string parameter. Unlike ``str_to_list``, the value is not
    split at commas, and a quote that does not enclose the whole value is kept,
    since the value may be a secret. As with a CSV field, surrounding whitespace is
    removed, and so are enclosing double quotes, with doubled quotes between them
    taken as one.
    """
    s = s.strip()
    if len(s) >= 2 and s.startswith('"') and s.endswith('"'):
        s = s[1:-1].replace('""', '"').strip()
    return s


def str_to_bool(s) -> bool:
    s_lower = str_to_str(s).lower()
    if s_lower in ["true", "yes", "y"]:
        return True
    if s_lower in ["false", "no", "n"]:
        return False
    raise ValueError(f"Invalid boolean parameter: {s}")


def _bool_or_literal_converter(literals: tuple) -> Callable[[str], Any]:
    """
    Returns the converter for a union of ``bool`` and ``Literal`` types, e.g.
    ``bool | Literal["remember", "external"]``. A string equal to one of the
    literal values, ignoring the case, is converted to that value. Any other string
    is converted to a boolean.
    """
    str_literals = [lit for lit in literals if isinstance(lit, str)]

    def conv(s: str) -> Any:
        s_lower = str_to_str(s).lower()
        for lit in str_literals:
            if s_lower == lit.lower():
                return lit
        try:
            return str_to_bool(s)
        except ValueError:
            raise ValueError(
                f"Invalid parameter: {s}. Expected a boolean or one of {str_literals}."
            ) from None

    return conv


def str_to_int(s: str) -> int:
    return int(str_to_str(s))


def _union_to_converter(args: tuple) -> Callable[[str], Any]:
    """
    Returns the converter for a union with the given members.

    A union with a single non-None member uses that member's converter. A union
    with a list member, e.g. ``str | list[str]``, uses the converter of that list
    member, since a list is a valid value for every such parameter.
    """
    non_none = [a for a in args if a is not type(None)]
    literal_args = [a for a in non_none if get_origin(a) is Literal]
    non_literal = [a for a in non_none if get_origin(a) is not Literal]
    if non_literal == [bool] and literal_args:
        literals = tuple(value for lit in literal_args for value in get_args(lit))
        return _bool_or_literal_converter(literals)
    if len(non_none) == 1:
        return _type_to_converter(non_none[0])
    list_args = [a for a in non_none if a is list or get_origin(a) is list]
    if list_args:
        return _type_to_converter(list_args[0])
    return str_to_str


def _str_to_bool_field(s: str) -> bool:
    s_lower = s.lower()
    if s_lower in ["true", "yes", "y"]:
        return True
    if s_lower in ["false", "no", "n"]:
        return False
    raise ValueError(f"Invalid boolean value: {s}")


# Converters of a single, already parsed, list element.
_LIST_ELEMENT_CONVERTERS: dict[Any, Callable[[str], Any]] = {
    int: int,
    bool: _str_to_bool_field,
}


def _list_to_converter(args: tuple) -> Callable[[str], Any]:
    """
    Returns the converter for a list with the given element type. The elements of
    a ``list[int]`` or ``list[bool]`` are converted one by one. Any other list is
    returned as a list of strings.
    """
    elem_conv = _LIST_ELEMENT_CONVERTERS.get(args[0] if args else str)
    if elem_conv is None:
        return str_to_list

    def conv(s: str) -> list:
        return [elem_conv(fld) for fld in str_to_list(s)]

    return conv


def _type_to_converter(annotation) -> Callable[[str], Any]:
    """
    Returns the string-to-value converter that best matches a type annotation.

    Handles the common scalar types (str, bool, int), generic collections
    (list, dict), Optional variants, unions with a list member, and unions of
    ``bool`` and ``Literal`` types, e.g. ``bool | Literal["remember", "external"]``
    used by several FastMCP providers. Falls back to ``str_to_str`` for any
    annotation that does not match a known pattern.
    """
    origin = get_origin(annotation)
    args = get_args(annotation)

    if origin is Union or isinstance(annotation, _types.UnionType):
        return _union_to_converter(args)

    if annotation is bool:
        return str_to_bool
    if annotation is int:
        return str_to_int
    if annotation is list or origin is list:
        return _list_to_converter(args)
    if annotation is dict or origin is dict:
        return str_to_dict
    return str_to_str


def _import_type(qualified_name: str) -> type:
    """
    Imports and returns the class identified by ``qualified_name`` (e.g.
    ``"fastmcp.server.auth.providers.google.GoogleProvider"``).
    Raises ``ImportError`` if the name is not qualified or the module cannot be
    imported, and ``AttributeError`` if the class does not exist.
    """
    module_name, _, class_name = qualified_name.rpartition(".")
    if not module_name:
        raise ImportError(
            "The name must include the full module path of the class, e.g. "
            "fastmcp.server.auth.providers.google.GoogleProvider."
        )
    return getattr(importlib.import_module(module_name), class_name)


def str_to_dict(s) -> dict[str, str]:
    fields = str_to_list(s)
    if (len(fields) % 2) != 0:
        raise ValueError(
            f"Invalid dictionary parameter: {s}. "
            "The dictionary must be provided as a plain list of keys and values."
        )
    return {fields[i]: fields[i + 1] for i in range(0, len(fields) - 1, 2)}


@dataclass
class AuthParameter:
    name: str
    conv: Callable[[str], Any] = lambda v: str_to_str(v)
    env_name: str | None = None


@dataclass
class AuthProviderInfo:
    provider_type: type[AuthProvider]
    parameters: list[AuthParameter]
    provider_name: str | None = None
    env_prefix: str = _EXA_ENV_PREFIX
    legacy_env_prefix: str | None = None


_FASTMCP_V2_PREFIXES: dict[str, str] = {
    "fastmcp.server.auth.providers.auth0.Auth0Provider": "FASTMCP_SERVER_AUTH_AUTH0_",
    "fastmcp.server.auth.providers.aws.AWSCognitoProvider": "FASTMCP_SERVER_AUTH_AWS_COGNITO_",
    "fastmcp.server.auth.providers.azure.AzureProvider": "FASTMCP_SERVER_AUTH_AZURE_",
    "fastmcp.server.auth.providers.google.GoogleProvider": "FASTMCP_SERVER_AUTH_GOOGLE_",
    "fastmcp.server.auth.providers.workos.AuthKitProvider": "FASTMCP_SERVER_AUTH_AUTHKITPROVIDER_",
}


def _get_constructor_signature(provider_type: type) -> inspect.Signature:
    """
    Returns the signature of the ``provider_type`` constructor, without failing on
    annotations with names that cannot be resolved at runtime.

    Before Python 3.14, such annotations can only exist as strings, e.g. with
    ``from __future__ import annotations``, and are returned as they are. Starting
    with Python 3.14, annotations are evaluated lazily, and ``inspect.signature``
    would fail on them. Instead, the names that cannot be resolved are returned as
    forward references, e.g. ``list[ForwardRef('AnyHttpUrl')]``.
    """
    if sys.version_info >= (3, 14):
        import annotationlib  # pylint: disable=import-outside-toplevel

        return inspect.signature(
            provider_type.__init__, annotation_format=annotationlib.Format.FORWARDREF
        )
    return inspect.signature(provider_type.__init__)


def _resolve_annotation(annotation: Any, globalns: dict[str, Any]) -> Any:
    """
    Resolves a single annotation, including any forward references in it, in the
    given global namespace.

    Before Python 3.14, there is no public API that resolves a single annotation,
    only ``get_type_hints``, which resolves all annotations of an object.
    The annotation is therefore attached to a dummy function, as if it were the
    annotation of a parameter, and resolved with ``get_type_hints``. The names are
    looked up in ``globalns``, which should be the globals of the module where the
    annotation comes from, not this one.

    Raises an exception, e.g. ``NameError``, if the annotation cannot be resolved.
    """

    def holder() -> None:
        # Never called. Only carries the annotation for get_type_hints.
        pass

    holder.__annotations__ = {"value": annotation}
    return get_type_hints(holder, globalns=globalns)["value"]


def _get_constructor_type_hints(provider_type: type) -> dict[str, Any]:
    """
    Returns the resolved type hints of the ``provider_type`` constructor.

    The hints are resolved with ``get_type_hints``. Only if that fails, each
    parameter annotation is resolved separately. Some providers import the
    types used in their annotations only under ``TYPE_CHECKING``, e.g.
    ``AnyHttpUrl`` in ``AzureProvider``. Such annotations cannot be resolved at
    runtime, and a warning is logged for each of them. The parameters annotated
    with them get the default string converter, while all other parameters keep
    their types. Starting with Python 3.14, a partially resolved annotation, e.g.
    ``list[ForwardRef('AnyHttpUrl')]``, is kept, so that the parameter still gets
    the converter of the resolved part, e.g. a list of strings.
    """
    try:
        hints = get_type_hints(provider_type.__init__)
    except Exception:  # pylint: disable=broad-exception-caught
        return _resolve_each_type_hint(provider_type)
    hints.pop("return", None)
    return hints


def _resolve_each_type_hint(provider_type: type) -> dict[str, Any]:
    """
    Resolves the type hint of each ``provider_type`` constructor parameter
    separately. See ``_get_constructor_type_hints``.
    """
    fn = inspect.unwrap(provider_type.__init__)
    globalns = getattr(fn, "__globals__", {})
    hints = {}
    for name, param in _get_constructor_signature(provider_type).parameters.items():
        annotation = param.annotation
        if (
            annotation is inspect.Parameter.empty
            or param.kind in _SKIP_KINDS
            or name in _SKIP_PARAMS
        ):
            continue
        try:
            hints[name] = _resolve_annotation(annotation, globalns)
        except Exception as error:  # pylint: disable=broad-exception-caught
            # Resolving an annotation evaluates arbitrary expressions, which can
            # raise any exception, e.g. NameError, SyntaxError, AttributeError,
            # TypeError. A parameter that cannot be resolved must not stop the
            # server, but the error is logged.
            if isinstance(annotation, (str, ForwardRef)):
                logger.warning(
                    "Cannot resolve the type of the %s parameter %s (%s: %s). "
                    "It will be parsed as a string.",
                    provider_type.__qualname__,
                    name,
                    type(error).__name__,
                    error,
                )
            else:
                hints[name] = annotation
                logger.warning(
                    "Cannot fully resolve the type of the %s parameter %s "
                    "(%s: %s). The unresolved parts will be parsed as strings.",
                    provider_type.__qualname__,
                    name,
                    type(error).__name__,
                    error,
                )
    return hints


def _build_provider_info_from_type(provider_type: type) -> AuthProviderInfo:
    """
    Builds an ``AuthProviderInfo`` by introspecting the constructor of
    ``provider_type``.

    The env var prefix is derived from the class name as
    ``FASTMCP_SERVER_AUTH_<CLASSNAME>_``.  For the five providers that were
    previously hardcoded (Auth0, AWS Cognito, Azure, Google, AuthKit) the
    corresponding FastMCP v2 prefix is stored in ``legacy_env_prefix`` so that
    old deployments continue to work without reconfiguration.

    Each constructor parameter is mapped to a string converter via
    ``_type_to_converter``. Parameters without a type annotation default to
    ``str_to_str``.
    """
    hints = _get_constructor_type_hints(provider_type)

    sig = _get_constructor_signature(provider_type)
    parameters = [
        AuthParameter(name=pname, conv=_type_to_converter(hints.get(pname, str)))
        for pname, param in sig.parameters.items()
        if pname != "self"
        and param.kind not in _SKIP_KINDS
        and pname not in _SKIP_PARAMS
    ]

    qualified_name = f"{provider_type.__module__}.{provider_type.__qualname__}"
    return AuthProviderInfo(
        provider_type=provider_type,
        parameters=parameters,
        provider_name=qualified_name,
        env_prefix=f"FASTMCP_SERVER_AUTH_{provider_type.__name__.upper()}_",
        legacy_env_prefix=_FASTMCP_V2_PREFIXES.get(qualified_name),
    )


_generic_providers = [
    AuthProviderInfo(
        provider_type=JWTVerifier,
        parameters=[
            AuthParameter("public_key"),
            AuthParameter("jwks_uri"),
            AuthParameter("issuer", str_to_list),
            AuthParameter("audience", str_to_list),
            AuthParameter("algorithm"),
            AuthParameter("required_scopes", str_to_list),
            AuthParameter("base_url"),
        ],
    ),
    AuthProviderInfo(
        provider_type=IntrospectionTokenVerifier,
        parameters=[
            AuthParameter("introspection_url"),
            AuthParameter("client_id"),
            AuthParameter("client_secret"),
            AuthParameter("timeout_seconds", str_to_int),
            AuthParameter("audience", str_to_list),
            AuthParameter("required_scopes", str_to_list),
            AuthParameter("base_url"),
        ],
    ),
    AuthProviderInfo(
        provider_type=RemoteAuthProvider,
        parameters=[
            AuthParameter("authorization_servers", str_to_list),
            AuthParameter("base_url"),
            AuthParameter("resource_name"),
            AuthParameter("resource_documentation"),
            AuthParameter("scopes_supported", str_to_list),
        ],
    ),
    AuthProviderInfo(
        provider_type=OAuthProxy,
        parameters=[
            AuthParameter("upstream_authorization_endpoint"),
            AuthParameter("upstream_token_endpoint"),
            AuthParameter("upstream_client_id"),
            AuthParameter("upstream_client_secret"),
            AuthParameter("upstream_revocation_endpoint"),
            AuthParameter("base_url"),
            AuthParameter("redirect_path"),
            AuthParameter("issuer_url"),
            AuthParameter("service_documentation_url"),
            AuthParameter("allowed_client_redirect_uris", str_to_list),
            AuthParameter("valid_scopes", str_to_list),
            AuthParameter("forward_pkce", str_to_bool),
            AuthParameter("token_endpoint_auth_method"),
            AuthParameter("extra_authorize_params", str_to_dict),
            AuthParameter("extra_token_params", str_to_dict),
            # Setting jwt_signing_key to a stable independent secret decouples
            # JWT signing and the storage directory fingerprint from
            # upstream_client_secret. Without it, rotating upstream_client_secret
            # changes the storage fingerprint, silently moving to a new empty
            # directory and invalidating all existing client registrations.
            AuthParameter("jwt_signing_key"),
        ],
    ),
]


def exa_provider_name(provider_type: type[AuthProvider]) -> str:
    return f"exa.{provider_type.__module__}.{provider_type.__qualname__}"


def provider_name(provider_info: AuthProviderInfo) -> str:
    if provider_info.provider_name is not None:
        return provider_info.provider_name
    return exa_provider_name(provider_info.provider_type)


def parameter_env_name(provider_info: AuthProviderInfo, param: AuthParameter) -> str:
    env_name = param.env_name if param.env_name is not None else param.name.upper()
    return f"{provider_info.env_prefix}{env_name}"


def exa_parameter_env_name(param: AuthParameter) -> str:
    # We don't use the class name in the environment variable names. In the future,
    # this can potentially create a name clash between the parameters of JWTVerifier
    # and either OAuthProxy or RemoteAuthProvider. This is very unlikely though,
    # and we will deal with if and when it happens.
    env_name = param.env_name if param.env_name is not None else param.name.upper()
    return f"{_EXA_ENV_PREFIX}{env_name}"


@cache
def _get_generic_provider_map() -> dict[str, AuthProviderInfo]:
    """
    Indexes all known providers by their names as they would apper in the
    FASTMCP_SERVER_AUTH envar. OAuthProxy is also indexed by its documented name.
    """
    providers = {provider_name(provider): provider for provider in _generic_providers}
    providers[_OAUTH_PROXY_NAME] = providers[exa_provider_name(OAuthProxy)]
    return providers


@cache
def _get_verifier_map() -> dict[str, AuthProviderInfo]:
    """
    Indexes all known Token Verifiers by their names.
    """
    return {
        provider_name(ver_type): ver_type
        for ver_type in _generic_providers
        if issubclass(ver_type.provider_type, TokenVerifier)
    }


def _create_dynamodb_storage() -> Any:
    from key_value.aio.stores.dynamodb import DynamoDBStore

    table_name = os.environ.get(ENV_DYNAMODB_TABLE_NAME)
    if not table_name:
        raise ValueError(
            f"{ENV_DYNAMODB_TABLE_NAME} is required for the 'dynamodb' backend."
        )
    return DynamoDBStore(
        table_name=table_name,
        region_name=os.environ.get(ENV_DYNAMODB_REGION_NAME) or None,
        endpoint_url=os.environ.get(ENV_DYNAMODB_ENDPOINT_URL) or None,
        aws_access_key_id=os.environ.get(ENV_DYNAMODB_AWS_ACCESS_KEY_ID) or None,
        aws_secret_access_key=os.environ.get(ENV_DYNAMODB_AWS_SECRET_ACCESS_KEY)
        or None,
        aws_session_token=os.environ.get(ENV_DYNAMODB_AWS_SESSION_TOKEN) or None,
    )


def _create_redis_storage() -> Any:
    from key_value.aio.stores.redis import RedisStore

    if url := os.environ.get(ENV_REDIS_URL):
        try:
            return RedisStore(url=url)
        except ValueError:
            # The error may quote a part of the password. It is not chained.
            raise AuthConfigError(f"Invalid value of {ENV_REDIS_URL}.") from None
    return RedisStore(
        host=os.environ.get(ENV_REDIS_HOST, "localhost"),
        port=int(os.environ.get(ENV_REDIS_PORT, "6379")),
        db=int(os.environ.get(ENV_REDIS_DB, "0")),
        password=os.environ.get(ENV_REDIS_PASSWORD) or None,
    )


def _create_mongodb_storage() -> Any:
    from key_value.aio.stores.mongodb import MongoDBStore

    url = os.environ.get(ENV_MONGODB_URL)
    if not url:
        raise ValueError(f"{ENV_MONGODB_URL} is required for the 'mongodb' backend.")
    kwargs: dict[str, Any] = {"url": url}
    if db_name := os.environ.get(ENV_MONGODB_DB_NAME):
        kwargs["db_name"] = db_name
    return MongoDBStore(**kwargs)


def create_client_storage() -> Any:
    """
    Returns an ``AsyncKeyValue`` storage backend for OAuth state based on
    ``EXA_MCP_OAUTH_STORAGE_BACKEND``, or ``None`` to let FastMCP use its default
    (encrypted ``FileTreeStore``).

    Valid values:
    - unset or ``filetree``: FastMCP default — encrypted FileTreeStore, NFS-safe
    - ``memory``: in-memory MemoryStore, no persistence, no corruption risk
    - ``dynamodb``: AWS DynamoDB — requires ``EXA_MCP_OAUTH_DYNAMODB_TABLE_NAME``
    - ``redis``: Redis — configure via ``EXA_MCP_OAUTH_REDIS_URL`` or host/port vars
    - ``mongodb``: MongoDB — requires ``EXA_MCP_OAUTH_MONGODB_URL``
    """
    backend = os.environ.get(ENV_STORAGE_BACKEND, "").strip().lower()
    if not backend or backend == "filetree":
        return None
    if backend == "memory":
        from key_value.aio.stores.memory import MemoryStore

        return MemoryStore()
    if backend == "dynamodb":
        return _create_dynamodb_storage()
    if backend == "redis":
        return _create_redis_storage()
    if backend == "mongodb":
        return _create_mongodb_storage()
    raise ValueError(
        f"Unknown storage backend '{backend}'. "
        "Valid values: 'filetree' (default), 'memory', 'dynamodb', 'redis', 'mongodb'."
    )


def create_auth_provider(
    provider_info: AuthProviderInfo, **extra_kwargs
) -> AuthProvider:
    """
    Instantiates the provider described by ``provider_info`` by reading its
    parameters from environment variables.

    For each parameter the primary env var name (built from ``env_prefix``) is
    checked first. If it is absent and ``legacy_env_prefix`` is set, the
    corresponding legacy name is tried as a fallback, preserving backward
    compatibility with FastMCP v2 env var naming conventions.

    Raises ``AuthConfigError`` if a value is invalid, or if both names are set, to
    different values.
    """
    kwargs = {}
    for param in provider_info.parameters:
        env = parameter_env_name(provider_info, param)
        legacy_env = None
        if provider_info.legacy_env_prefix is not None:
            legacy_env = (
                f"{provider_info.legacy_env_prefix}"
                f"{param.env_name if param.env_name is not None else param.name.upper()}"
            )
        if env in os.environ:
            kwargs[param.name] = _convert_env(param, env)
            if (
                (legacy_env is not None)
                and (legacy_env in os.environ)
                and (_convert_env(param, legacy_env) != kwargs[param.name])
            ):
                # The values are not shown, they may be secrets.
                raise AuthConfigError(
                    f"Both {env} and its legacy name {legacy_env} are set, to "
                    "different values. Remove one of them."
                )
        elif (legacy_env is not None) and (legacy_env in os.environ):
            kwargs[param.name] = _convert_env(param, legacy_env)
    if "client_storage" not in kwargs and "client_storage" not in extra_kwargs:
        if (
            "client_storage"
            in _get_constructor_signature(provider_info.provider_type).parameters
        ):
            storage = create_client_storage()
            if storage is not None:
                kwargs["client_storage"] = storage
    return provider_info.provider_type(**kwargs, **extra_kwargs)


def _check_verifier_not_ambiguous() -> None:
    """
    Raises ``AuthConfigError`` if both a JWT and an introspection Token Verifier are
    configured. Only one can be used, and it is not clear which one is intended.
    An empty value is taken as not configured.
    """
    introspection_env = f"{_EXA_ENV_PREFIX}INTROSPECTION_URL"
    if not os.environ.get(introspection_env):
        return
    for jwt_env in (f"{_EXA_ENV_PREFIX}JWKS_URI", f"{_EXA_ENV_PREFIX}PUBLIC_KEY"):
        if os.environ.get(jwt_env):
            raise AuthConfigError(
                f"Both {jwt_env} and {introspection_env} are set. They select "
                "different Token Verifiers. Remove one of them."
            )


def get_token_verifier(provider_name: str) -> tuple[TokenVerifier, str]:
    """
    Creates one of the known types of a Token Verifier. This can be either
    the requested Auth Provider itself, or a part of the requested Auth Provider.
    In the latter case, the function will create whatever Verifier it can create
    with the information given in the environment variables. Will raise ValueError
    if it can create none. If the requested Auth Provider is itself a Token
    Verifier, the error raised by its constructor is not converted. Otherwise, will
    raise AuthConfigError if more than one Verifier type is configured.
    Args:
        provider_name: requested Auth Provider.
    """

    # First check if the requested Auth provider is one of the Token Verifier types:
    provider_map = _get_generic_provider_map()
    verifier_map = _get_verifier_map()
    verifier_type = verifier_map.get(provider_name)
    if verifier_type is not None:
        provider = create_auth_provider(provider_map[provider_name])
        return provider, provider_name

    # If the requested provider is not a Token Verifier than create a Token Verifier
    # that sufficient parameters are provided for.
    _check_verifier_not_ambiguous()
    errors = []
    for ver_name in verifier_map:
        try:
            verifier = create_auth_provider(provider_map[ver_name])
            return verifier, ver_name
        except (TypeError, ValueError) as error:
            # A missing required parameter is a TypeError.
            errors.append(f"{ver_name}: {error}")
    raise ValueError(
        "Insufficient parameters to create any of the supported "
        f"Token Verifier types. {'; '.join(errors)}"
    )


def _create_selected_provider(provider_name: str) -> AuthProvider:
    """
    Creates the provider with the given name. See ``get_auth_provider``.
    """
    generic_provider_map = _get_generic_provider_map()
    if provider_name in generic_provider_map:
        verifier, verifier_name = get_token_verifier(provider_name)
        if provider_name == verifier_name:
            return verifier
        return create_auth_provider(
            generic_provider_map[provider_name], token_verifier=verifier
        )
    if provider_name.startswith("exa."):
        raise ValueError(
            f"Unknown generic provider. Valid names: {', '.join(generic_provider_map)}."
        )
    provider_type = _import_type(provider_name)
    if not (
        isinstance(provider_type, type) and issubclass(provider_type, AuthProvider)
    ):
        raise TypeError("The name is not an AuthProvider class.")
    return create_auth_provider(_build_provider_info_from_type(provider_type))


def get_auth_provider() -> AuthProvider | None:
    """
    Creates an OAuth2 provider based on the class name stored in
    ``FASTMCP_SERVER_AUTH``.

    EXA generic providers (``exa.<module>.<Class>`` names) are constructed using
    the hardcoded ``_generic_providers`` list and ``EXA_AUTH_`` env var prefix.

    All other class names are handled dynamically: the class is imported, its
    constructor is introspected, and the provider is instantiated from env vars
    prefixed with ``FASTMCP_SERVER_AUTH_<CLASSNAME>_``.  For the five previously
    hardcoded FastMCP built-ins the old v2 prefix names are also accepted.

    Returns ``None`` only if ``FASTMCP_SERVER_AUTH`` is unset or empty.

    Raises ``AuthConfigError`` if the named class cannot be imported, or the provider
    cannot be constructed from the available env vars. The server must not run
    without authentication when a provider has been selected.
    """
    provider_name = os.environ.get(ENV_PROVIDER_TYPE)
    if not provider_name:
        return None

    try:
        return _create_selected_provider(provider_name)
    except AuthConfigError:
        raise
    except Exception as error:
        raise AuthConfigError(
            f"Cannot create the auth provider {provider_name}, selected in "
            f"{ENV_PROVIDER_TYPE}. {type(error).__name__}: {error}"
        ) from error


def get_auth_kwargs() -> dict[str, AuthProvider]:
    """
    A helper function that builds kwargs with an optional `auth` parameter,
    to be used in the MCP server constructor.
    """
    provider = get_auth_provider()
    if provider is None:
        return {}
    return {"auth": provider}
