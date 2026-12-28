"""Protobuf request builders and helpers for the R|Protocol API.

Messages are sent as raw serialized Protocol Buffers inside WebSocket binary
frames. Every message carries a ``template_id`` (template_id field number
154467); the server responses are routed by that id.
"""

from __future__ import annotations

from google.protobuf.message import Message

from .proto_gen import (
    base_pb2,
    best_bid_offer_pb2,
    last_trade_pb2,
    request_heartbeat_pb2,
    request_login_pb2,
    request_logout_pb2,
    request_market_data_update_pb2,
    request_rithmic_system_info_pb2,
    response_heartbeat_pb2,
    response_login_pb2,
    response_logout_pb2,
    response_market_data_update_pb2,
    response_rithmic_system_info_pb2,
)

# Template ids from the Reference Guide (Section 1).
T_LOGIN_REQUEST = 10
T_LOGIN_RESPONSE = 11
T_LOGOUT_REQUEST = 12
T_LOGOUT_RESPONSE = 13
T_SYSTEM_INFO_REQUEST = 16
T_SYSTEM_INFO_RESPONSE = 17
T_HEARTBEAT_REQUEST = 18
T_HEARTBEAT_RESPONSE = 19
T_REJECT = 75
T_FORCED_LOGOUT = 77
T_MARKET_DATA_UPDATE_REQUEST = 100
T_MARKET_DATA_UPDATE_RESPONSE = 101
T_LAST_TRADE = 150
T_BEST_BID_OFFER = 151

TEMPLATE_NAMES = {
    T_LOGIN_REQUEST: "RequestLogin",
    T_LOGIN_RESPONSE: "ResponseLogin",
    T_LOGOUT_REQUEST: "RequestLogout",
    T_LOGOUT_RESPONSE: "ResponseLogout",
    T_SYSTEM_INFO_REQUEST: "RequestRithmicSystemInfo",
    T_SYSTEM_INFO_RESPONSE: "ResponseRithmicSystemInfo",
    T_HEARTBEAT_REQUEST: "RequestHeartbeat",
    T_HEARTBEAT_RESPONSE: "ResponseHeartbeat",
    T_REJECT: "Reject",
    T_FORCED_LOGOUT: "ForcedLogout",
    T_MARKET_DATA_UPDATE_REQUEST: "RequestMarketDataUpdate",
    T_MARKET_DATA_UPDATE_RESPONSE: "ResponseMarketDataUpdate",
    T_LAST_TRADE: "LastTrade",
    T_BEST_BID_OFFER: "BestBidOffer",
}

# RequestLogin.template_version expected by current Rithmic servers.
# Matches the official SampleMD.py / SampleMD.js.
LOGIN_TEMPLATE_VERSION = "5.55"
APP_NAME = "rithmic_demo.py"
APP_VERSION = "0.1.0"

UpdateBits = request_market_data_update_pb2.RequestMarketDataUpdate.UpdateBits
MarketRequest = request_market_data_update_pb2.RequestMarketDataUpdate.Request


def encode(message: Message) -> bytes:
    return message.SerializeToString()


def decode_template_id(payload: bytes) -> int:
    base = base_pb2.Base()
    base.ParseFromString(payload)
    return base.template_id


def build_request_system_info() -> bytes:
    rq = request_rithmic_system_info_pb2.RequestRithmicSystemInfo()
    rq.template_id = T_SYSTEM_INFO_REQUEST
    rq.user_msg.append("hello")
    return encode(rq)


def build_request_heartbeat() -> bytes:
    rq = request_heartbeat_pb2.RequestHeartbeat()
    rq.template_id = T_HEARTBEAT_REQUEST
    return encode(rq)


def build_request_login(
    *,
    system_name: str,
    user: str,
    password: str,
    infra_type: int = request_login_pb2.RequestLogin.SysInfraType.TICKER_PLANT,
) -> bytes:
    rq = request_login_pb2.RequestLogin()
    rq.template_id = T_LOGIN_REQUEST
    rq.template_version = LOGIN_TEMPLATE_VERSION
    rq.user_msg.append("hello")
    rq.user = user
    rq.password = password
    rq.app_name = APP_NAME
    rq.app_version = APP_VERSION
    rq.system_name = system_name
    rq.infra_type = infra_type
    return encode(rq)


def build_request_market_data_update(
    *,
    exchange: str,
    symbol: str,
    subscribe: bool,
    update_bits: int = UpdateBits.LAST_TRADE | UpdateBits.BBO,
) -> bytes:
    rq = request_market_data_update_pb2.RequestMarketDataUpdate()
    rq.template_id = T_MARKET_DATA_UPDATE_REQUEST
    rq.user_msg.append("hello")
    rq.symbol = symbol
    rq.exchange = exchange
    rq.request = MarketRequest.SUBSCRIBE if subscribe else MarketRequest.UNSUBSCRIBE
    rq.update_bits = update_bits
    return encode(rq)


def build_request_logout() -> bytes:
    rq = request_logout_pb2.RequestLogout()
    rq.template_id = T_LOGOUT_REQUEST
    rq.user_msg.append("hello")
    return encode(rq)


def parse_response_login(payload: bytes):
    rp = response_login_pb2.ResponseLogin()
    rp.ParseFromString(payload)
    return rp


def parse_response_system_info(payload: bytes):
    rp = response_rithmic_system_info_pb2.ResponseRithmicSystemInfo()
    rp.ParseFromString(payload)
    return rp


def parse_response_market_data_update(payload: bytes):
    rp = response_market_data_update_pb2.ResponseMarketDataUpdate()
    rp.ParseFromString(payload)
    return rp


def parse_last_trade(payload: bytes):
    msg = last_trade_pb2.LastTrade()
    msg.ParseFromString(payload)
    return msg


def parse_best_bid_offer(payload: bytes):
    msg = best_bid_offer_pb2.BestBidOffer()
    msg.ParseFromString(payload)
    return msg
