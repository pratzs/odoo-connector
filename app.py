import os
import logging
import socket
import hmac
import hashlib
import base64
import json
import schedule
import time
import shopify
import concurrent.futures
import requests
import random
import xmlrpc.client
import ssl
import gc
import smtplib
import pytz
from urllib.parse import urlparse, parse_qs
from flask import Flask, request, jsonify, render_template, session, url_for, render_template_string, redirect
from contextlib import redirect_stdout
import io
import threading
from diagnose import run_diagnosis
from datetime import datetime, timedelta
from functools import wraps
from sqlalchemy import text
from email.message import EmailMessage
from rq import Retry
from rq.command import send_stop_job_command
from rq.job import Job
from rq.worker import BaseWorker
# --- CUSTOM MODULES ---
from models import db, ProductMap, SyncLog, AppSetting, CustomerMap, ProcessedOrder, Shop, FailedSyncOrder, SyncHealth
from odoo_client import OdooClient
import shopify_tokens
# from security_utils import require_shopify_session 
# --- UTILS (Merged & Clean) ---
from utils import (
    conn,
    q_default,
    q_critical,
    get_config,
    get_shop_company_id,
    set_config,
    log_event,
    acquire_distributed_lock,
    get_odoo_connection,
    setup_shopify_session,
    automate_webhook_registration,
    send_inventory_alert,
    search_odoo_products,
    SMTP_SERVER,
    SMTP_PORT,
    SMTP_FROM,
)
# --- SERVICES ---
from services.orders import process_order_data
from services.products import (
    sync_products_master, 
    process_product_data, 
    archive_shopify_duplicates, 
    cleanup_shopify_products,
    find_shopify_product_by_sku
)
from services.customers import sync_customers_master
from services.refunds import process_refund_data
from services.returns import sync_odoo_returns
from services import gdpr as gdpr_service
from services.payments import sync_odoo_payments, scheduled_payment_sync

try:
    from services.cancellations import process_cancellation, sync_odoo_cancellations
    from services.fulfillments import sync_odoo_fulfillments
except ImportError:
    print("⚠️ Warning: Cancellation or Fulfillment services missing. Skipping import.")

socket.setdefaulttimeout(60)
        
# --- DECORATOR: ENSURE SESSION IS VALID ---
def require_shopify_session(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        # 1. Try URL parameters (standard)
        shop_url = request.args.get('shop')
        
        # 2. Try Form Data (for the HTML Connect Form)
        if not shop_url:
            shop_url = request.form.get('shop') or request.form.get('shop_url')
            
        # 3. Try JSON Body (for Dashboard AJAX calls)
        if not shop_url and request.is_json:
            try:
                data = request.get_json(silent=True)
                if data:
                    shop_url = data.get('shop') or data.get('shop_url')
            except: pass

        # 🛑 BLOCK IF STILL MISSING
        if not shop_url:
            print("❌ Security Block: Request missing 'shop' parameter.")
            return jsonify({"error": "Missing shop parameter"}), 400
            
        # 4. Activate Session
        if not setup_shopify_session(shop_url):
            return jsonify({"error": "Invalid or expired Shopify Session"}), 401
            
        return f(*args, **kwargs)
    return decorated_function

# --- PUBLIC APP CONFIG ---
SHOPIFY_API_KEY = os.getenv('SHOPIFY_API_KEY')
SHOPIFY_API_SECRET = os.getenv('SHOPIFY_API_SECRET')
APP_URL = os.getenv('HOST')
SHOPIFY_API_VERSION = os.getenv('SHOPIFY_API_VERSION', '2025-10')

# NOTE: this constant is DEAD under managed install. shopify.app.toml sets
# use_legacy_install_flow = false, so Shopify grants exactly the scopes declared in that
# file and ignores the `scope=` parameter built from this list at /auth (below).
# It asks for 38; only 17 are declared and granted. Do not "fix" a permissions error by
# editing this list, it will change nothing. Edit access_scopes in shopify.app.toml,
# then redeploy the app config, which requires every merchant to re-approve.
SCOPES = (
    "read_products,write_products,"
    "read_product_listings,write_product_listings,"
    "read_customers,write_customers,"
    "read_orders,write_orders,read_all_orders,"
    "read_draft_orders,write_draft_orders,"
    "read_inventory,write_inventory,"
    "read_locations,write_locations,"
    "read_shipping,write_shipping,"
    "read_assigned_fulfillment_orders,write_assigned_fulfillment_orders,"
    "read_merchant_managed_fulfillment_orders,write_merchant_managed_fulfillment_orders,"
    "read_third_party_fulfillment_orders,write_third_party_fulfillment_orders,"
    "read_fulfillments,write_fulfillments," # Added for sync consistency
    "read_files,write_files,"
    "read_reports,write_reports,"
    "read_price_rules,write_price_rules,"
    "read_discounts,write_discounts,"
    "read_returns,write_returns,"
    "read_companies,write_companies,"
    "write_payments"
)

FREE_STORES = [
    "vjtrading.myshopify.com",
    "your-dev-store.myshopify.com"
]

# [ADD THIS BLOCK] -> This tells the library your keys globally
shopify.Session.setup(api_key=SHOPIFY_API_KEY, secret=SHOPIFY_API_SECRET)

# --- FIX: PATCH SHOPIFY LIBRARY FOR 2025-01 API ---
try:
    from shopify.resources.fulfillment_order import FulfillmentOrder
except ImportError:
    # 1. Define missing FulfillmentOrder class (Fixes "has no attribute 'FulfillmentOrder'")
    class FulfillmentOrder(shopify.ShopifyResource):
        _prefix_source = "/orders/$order_id/"
        _plural = "fulfillment_orders"
    shopify.FulfillmentOrder = FulfillmentOrder

# 2. CRITICAL FIX FOR 406 ERROR:
# The library defaults to the old URL: /orders/:id/fulfillments.json (Blocked by Shopify)
# This line forces it to use the new URL: /fulfillments.json
shopify.Fulfillment._prefix_source = "/"
# ---------------------------------------------------

app = Flask(__name__)

app.secret_key = os.getenv('FLASK_SECRET_KEY')

# --- SENTRY ERROR TRACKING ---
import sentry_sdk
from sentry_sdk.integrations.flask import FlaskIntegration
from sentry_sdk.integrations.rq import RqIntegration
_sentry_dsn = os.getenv('SENTRY_DSN')
if _sentry_dsn:
    sentry_sdk.init(
        dsn=_sentry_dsn,
        integrations=[FlaskIntegration(), RqIntegration()],
        traces_sample_rate=0.1,
        send_default_pii=False,
    )

MAX_FAILED_ORDER_ATTEMPTS = 50  # Cap for FailedSyncOrder retry loop
WEBHOOK_RATE_LIMIT = 100        # Max webhook calls per minute per shop
HANDLED_WEBHOOK_TOPICS = {'orders/create', 'orders/updated', 'orders/paid', 'orders/cancelled', 'refunds/create'}

# --- CONFIGURATION ---
@app.after_request
def apply_multipass_cors(response):
    if request.path.startswith('/multipass/'):
        origin = request.headers.get('Origin', '')
        if _is_allowed_origin(origin):
            response.headers['Access-Control-Allow-Origin'] = origin
        response.headers['Vary'] = 'Origin'
    return response

database_url = os.getenv('DATABASE_URL', 'sqlite:///local.db')

if database_url:
    # 1. Fix Render's "postgres://" to standard "postgresql://"
    if database_url.startswith("postgres://"):
        database_url = database_url.replace("postgres://", "postgresql://", 1)
        
    # 2. IMPORTANT: Do NOT add +pg8000. 
    # SQLAlchemy will automatically use the new 'psycopg2' driver.

app.config['SQLALCHEMY_DATABASE_URI'] = database_url
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False

# 3. SET SSL MODE FOR PSYCOPG2 (Standard Driver)
# FIX: Robust DB connection settings to prevent "SSL Decryption" errors
app.config['SQLALCHEMY_ENGINE_OPTIONS'] = {
    "pool_pre_ping": True,      # <--- Checks if connection is alive before using it
    "pool_recycle": 300,        # <--- Refreshes connection every 5 minutes
    "pool_timeout": 30,
    "pool_size": 3,   # Sized for Supabase PgBouncer transaction mode (pooler already in DATABASE_URL)
    "max_overflow": 5,
    "connect_args": {
        "sslmode": "require",
        "keepalives": 1,
        "keepalives_idle": 30,
        "keepalives_interval": 10,
        "keepalives_count": 5
    }
}

SHOPIFY_LOCATION_ID = int(os.getenv('SHOPIFY_WAREHOUSE_ID', '0'))

db.init_app(app)

# --- DB INIT ---
with app.app_context():
    try:
        db.create_all()
        print("Database tables created/verified.")
    except Exception as e:
        print(f"CRITICAL DB INIT ERROR: {e}")

    # Lightweight column migrations — db.create_all() only creates missing
    # TABLES, not missing columns on tables that already exist. Each ALTER is
    # idempotent (IF NOT EXISTS on Postgres; the try/except covers other DBs).
    from sqlalchemy import text
    _column_migrations = [
        "ALTER TABLE clearance_mirror ADD COLUMN IF NOT EXISTS base_shopify_product_id VARCHAR(50)",
        "ALTER TABLE clearance_mirror ADD COLUMN IF NOT EXISTS base_drafted BOOLEAN DEFAULT FALSE",
        "ALTER TABLE clearance_mirror ADD COLUMN IF NOT EXISTS manual_price NUMERIC(10, 2)",
        # Expiring offline tokens (shopify_tokens.py). Nullable, no default:
        # a metadata-only change on Postgres, and NULL = legacy token.
        "ALTER TABLE shop ADD COLUMN IF NOT EXISTS access_token_expires_at TIMESTAMP",
        "ALTER TABLE shop ADD COLUMN IF NOT EXISTS refresh_token_enc VARCHAR(500)",
        "ALTER TABLE shop ADD COLUMN IF NOT EXISTS refresh_token_expires_at TIMESTAMP",
    ]
    for _stmt in _column_migrations:
        try:
            db.session.execute(text(_stmt))
            db.session.commit()
        except Exception as e:
            db.session.rollback()
            print(f"Column migration skipped ({_stmt[:60]}...): {e}")


def verify_shopify(data, hmac_header):
    secret = os.getenv('SHOPIFY_API_SECRET')
    if not secret: return False  # ← was True, now fails safely
    if not hmac_header: return False
    digest = hmac.new(secret.encode('utf-8'), data, hashlib.sha256).digest()
    return hmac.compare_digest(base64.b64encode(digest).decode(), hmac_header)
        

def sync_categories_only(shop_url):
    """
    Optimized ONE-TIME import of Categories from Shopify to Odoo.
    STRATEGY: Reverse-Linking to bypass POS crashes.
    FIX: Now passes shop_url to get_config so Company ID is found.
    """
    with app.app_context():
        # --- DYNAMIC CONNECT ---
        odoo = get_odoo_connection(shop_url)
        if not odoo or not setup_shopify_session(shop_url): 
            log_event('System', 'Error', "Category Sync Failed: Connection Error", shop_url=shop_url)
            return
        # -----------------------

        log_event('System', 'Info', "Starting eCommerce Category Sync (Reverse-Link Mode)...", shop_url=shop_url)
        
        # FIX: Added shop_url=shop_url here
        company_id = get_shop_company_id(shop_url)
        
        # 1. Load Odoo Data
        try:
            # We need product_tmpl_id for the reverse link
            domain = [['active', '=', True]]
            if company_id: domain.append(['company_id', '=', int(company_id)])

            odoo_prods = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                'product.product', 'search_read',
                [domain],
                {'fields': ['default_code', 'product_tmpl_id', 'public_categ_ids']}
            )
            odoo_map = {p['default_code']: p for p in odoo_prods if p.get('default_code')}
            
            cat_map = {}
            cats = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password, 
                'product.public.category', 'search_read', [[]], {'fields': ['id', 'name']})
            for c in cats: cat_map[c['name']] = c['id']
            
            log_event('System', 'Info', f"Loaded {len(odoo_map)} Products and {len(cat_map)} eCommerce Categories.", shop_url=shop_url)
        except Exception as e: 
            log_event('System', 'Error', f"Category Setup Failed: {e}", shop_url=shop_url)
            return

        updated_count = 0
        processed_count = 0
        
        page = shopify.Product.find(limit=50)
        
        while page:
            for sp in page:
                processed_count += 1
                if processed_count % 50 == 0:
                    log_event('System', 'Info', f"Scanned {processed_count} Shopify products...", shop_url=shop_url)

                if not sp.product_type: continue
                
                variant = sp.variants[0] if sp.variants else None
                if not variant or not variant.sku: continue
                sku = variant.sku
                if sku.endswith('-UNIT'): sku = sku.replace('-UNIT', '')

                odoo_prod = odoo_map.get(sku)
                
                if not odoo_prod: continue
                if odoo_prod.get('public_categ_ids'): continue # Already has category

                try:
                    cat_name = sp.product_type.strip()
                    if not cat_name: continue

                    # Find or Create Category
                    cat_id = cat_map.get(cat_name)
                    if not cat_id:
                        log_event('System', 'Info', f"Creating new eCommerce Category: '{cat_name}'", shop_url=shop_url)
                        cat_id = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password, 
                            'product.public.category', 'create', [{'name': cat_name}])
                        cat_map[cat_name] = cat_id
                    
                    # --- THE FIX: Write to the CATEGORY, not the Product ---
                    tmpl_id = odoo_prod['product_tmpl_id'][0]
                    
                    odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password, 
                        'product.public.category', 'write', 
                        [[cat_id], {'product_tmpl_ids': [(4, tmpl_id)]}]
                    )
                    
                    updated_count += 1
                    odoo_prod['public_categ_ids'] = [cat_id]
                    log_event('System', 'Success', f"Linked {sku} -> '{cat_name}' (via Category)", shop_url=shop_url)

                except Exception as e:
                    log_event('System', 'Warning', f"Skipped {sku} due to Odoo Lock: {e}", shop_url=shop_url)

            if page.has_next_page(): 
                try: page = page.next_page()
                except: break
            else: break
        
        log_event('System', 'Success', f"Category Sync Finished. Updated {updated_count} products.", shop_url=shop_url)

        
def perform_inventory_sync(shop_url):
    """Runs inside the Worker Process..."""
    from utils import send_inventory_alert  # FIX: local import for RQ worker
    discrepancy_list = []
    
    with app.app_context():
        log_event('Inventory', 'Info', "Starting Inventory Sync...", shop_url=shop_url)
        
        odoo = get_odoo_connection(shop_url)
        if not odoo or not setup_shopify_session(shop_url): return

        # Bulk-load all settings for this shop in one query to avoid N+1
        _setting_keys = {'shopify_target_location_id', 'inventory_locations', 'inventory_field',
                         'sync_zero_stock', 'alert_threshold', 'alert_email',
                         'inventory_locations_exclude'}
        _rows = AppSetting.query.filter(
            AppSetting.shop_url == shop_url,
            AppSetting.key.in_(_setting_keys)
        ).all()
        _cfg = {}
        for r in _rows:
            try:
                _cfg[r.key] = json.loads(r.value)
            except Exception:
                _cfg[r.key] = r.value

        # --- AUTO-DETECT SHOPIFY LOCATION ---
        shopify_location_id = None
        try:
            saved_id = _cfg.get('shopify_target_location_id')

            if saved_id:
                shopify_location_id = int(saved_id)
            else:
                locs = shopify.Location.find()
                active_locs = [l for l in locs if l.active]

                if active_locs:
                    shopify_location_id = active_locs[0].id
                    log_event('Inventory', 'Info', f"Auto-selected Shopify Location: {active_locs[0].name} (ID: {shopify_location_id})", shop_url=shop_url)
                else:
                    log_event('Inventory', 'Error', "No active locations found in Shopify!", shop_url=shop_url)
                    return
        except Exception as e:
            log_event('Inventory', 'Error', f"Failed to detect Shopify Location: {e}", shop_url=shop_url)
            return

        # Load Configs from pre-fetched dict
        target_locations  = _cfg.get('inventory_locations') or []
        exclude_locations = _cfg.get('inventory_locations_exclude') or []
        target_field      = _cfg.get('inventory_field') or 'qty_available'

        # parent_ids / exclude_ids used by the stock.quant child_of query below.
        # We do NOT pre-expand locations to leaf IDs — that produces thousands of IDs
        # and makes the SQL IN clause enormous. Instead we pass parent IDs with the
        # child_of operator and let Odoo's parent_left/parent_right index handle it.
        parent_loc_ids  = [int(l) for l in target_locations]  if target_locations  else []
        exclude_loc_ids = [int(e) for e in exclude_locations] if exclude_locations else []
        skip_zero        = _cfg.get('sync_zero_stock') in (True, 'true')
        alert_threshold  = int(_cfg.get('alert_threshold') or 50)
        alert_email      = _cfg.get('alert_email')

        # Clearance mirror SKUs ('{sku}-CLR') are managed by the separate
        # clearance pass (services/clearance.py). They have no Odoo default_code,
        # so if the main sync scanned them it would tombstone them to 0 and fight
        # the clearance pass — skip them here.
        clearance_suffix = get_config('clearance_sku_suffix', '-CLR', shop_url=shop_url) or '-CLR'

        # Company filter — only sync products belonging to this shop's Odoo company
        company_id = get_shop_company_id(shop_url)
        try:
            company_id = int(company_id) if company_id else None
        except (TypeError, ValueError):
            company_id = None

        # 1. FETCH SHOPIFY VARIANTS (ACTIVE ONLY)
        # Store only the two fields needed for inventory sync to minimise memory usage.
        # Full Shopify Product objects (with images, metafields, etc.) are ~100x larger.
        shopify_variants = {}  # sku -> {'inventory_item_id': int, 'inventory_quantity': int}
        try:
            page = shopify.Product.find(limit=250, status='active', fields='id,variants')
            while page:
                for p in page:
                    for v in p.variants:
                        if v.sku and not v.sku.endswith(clearance_suffix):
                            shopify_variants[v.sku] = {
                                'inventory_item_id': v.inventory_item_id,
                                'inventory_quantity': v.inventory_quantity or 0,
                            }
                    p.__dict__.clear()  # release the full product object immediately
                if page.has_next_page():
                    page = page.next_page()
                else:
                    break
        except Exception as e:
            log_event('Inventory', 'Error', f"Shopify Fetch Failed: {e}", shop_url=shop_url)
            return

        total_shopify = len(shopify_variants)
        gc.collect()

        # 2. RESOLVE ODOO IDs LOCALLY
        sku_to_odoo_id = {}
        all_skus = list(shopify_variants.keys())
        
        mappings = ProductMap.query.filter(ProductMap.shop_url == shop_url, ProductMap.sku.in_(all_skus)).all()
        for m in mappings:
            sku_to_odoo_id[m.sku] = m.odoo_product_id

        # Include previously-failed (-1) SKUs so they get retried every sync
        missing_skus = [sku for sku in all_skus if sku_to_odoo_id.get(sku, None) in (None, -1)]

        # Validate existing mappings: find any product.product IDs that have been
        # archived/replaced in Odoo since the mapping was created (e.g. product recreated).
        # One batch call checks all mapped IDs for active=True at once.
        known_ids = [pid for pid in sku_to_odoo_id.values() if pid and pid > 0]
        stale_skus = []
        if known_ids:
            try:
                VCHUNK = 200
                active_ids = set()
                for i in range(0, len(known_ids), VCHUNK):
                    chunk = known_ids[i:i+VCHUNK]
                    active_domain = [['id', 'in', chunk], ['active', '=', True]]
                    if company_id:
                        active_domain += ['|', ['company_id', '=', company_id], ['company_id', '=', False]]
                    active_res = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                        'product.product', 'search_read',
                        [active_domain],
                        {'fields': ['id']})
                    for r in active_res:
                        active_ids.add(r['id'])

                for sku, pid in list(sku_to_odoo_id.items()):
                    if pid and pid > 0 and pid not in active_ids:
                        stale_skus.append(sku)
                        del sku_to_odoo_id[sku]  # force re-lookup below

                if stale_skus:
                    log_event('Inventory', 'Warning',
                        f"Found {len(stale_skus)} stale Odoo mappings (product archived/replaced): {stale_skus[:10]}",
                        shop_url=shop_url)
                    missing_skus = list(set(missing_skus) | set(stale_skus))
            except Exception as e:
                log_event('Inventory', 'Warning', f"Stale-mapping check failed: {e}", shop_url=shop_url)

        if missing_skus:
            # Only log this once at start, not repeatedly
            log_event('Inventory', 'Info', f"Found {len(missing_skus)} unmapped items. Searching Odoo...", shop_url=shop_url)
            try:
                CHUNK = 10
                found_skus = set()

                for i in range(0, len(missing_skus), CHUNK):
                    chunk = missing_skus[i:i+CHUNK]
                    domain = [['default_code', 'in', chunk], ['active', '=', True]]
                    if company_id:
                        domain += ['|', ['company_id', '=', company_id], ['company_id', '=', False]]
                    res = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                        'product.product', 'search_read', [domain], {'fields': ['default_code']})

                    for r in res:
                        sku = r['default_code']
                        found_skus.add(sku)
                        sku_to_odoo_id[sku] = r['id']

                        existing = ProductMap.query.filter_by(shop_url=shop_url, sku=sku).first()
                        if existing:
                            existing.odoo_product_id = r['id']
                        else:
                            db.session.add(ProductMap(
                                shop_url=shop_url,
                                sku=sku,
                                odoo_product_id=r['id'],
                                shopify_variant_id='0'
                            ))

                # Tombstone SKUs with no active Odoo product — prevents infinite stale→unmapped cycle
                not_found = [s for s in missing_skus if s not in found_skus]
                for sku in not_found:
                    existing = ProductMap.query.filter_by(shop_url=shop_url, sku=sku).first()
                    if existing:
                        existing.odoo_product_id = 0
                    else:
                        db.session.add(ProductMap(
                            shop_url=shop_url,
                            sku=sku,
                            odoo_product_id=0,
                            shopify_variant_id='0'
                        ))
                if not_found:
                    log_event('Inventory', 'Warning',
                        f"Tombstoned {len(not_found)} SKUs with no active Odoo product: {not_found[:10]}",
                        shop_url=shop_url)

                db.session.commit()

            except Exception as e:
                db.session.rollback()
                log_event('Inventory', 'Warning', f"Fallback search failed: {e}", shop_url=shop_url)

        # 3. BATCH SYNC
        import math
        map_items = list(sku_to_odoo_id.items())
        valid_items = [(sku, pid) for sku, pid in map_items if pid > 0]
        all_valid_pids = list(set(pid for _, pid in valid_items))
        updates = 0
        post_sync_zero_skus = set()

        log_event('Inventory', 'Info',
            f"Starting batch sync: {len(valid_items)} mapped SKUs, {len(all_valid_pids)} unique Odoo products.",
            shop_url=shop_url)
        gc.collect()

        # --- Pre-fetch ALL Odoo data before entering the Shopify update loop ---
        # Order: stock first (1 call), then pack data only for products with stock > 0.
        # This minimises Odoo round-trips: if 200/1480 products have stock we make
        # 1 read_group + 1 pack read instead of 8 pack reads + 1 read_group.
        ODOO_CHUNK = 500
        pid_to_pack = {}
        pid_to_qty = {}
        pid_found_in_odoo = set()

        try:
            # Step 1: get stock quantities (1 Odoo call via child_of index)
            pid_to_qty = {pid: 0.0 for pid in all_valid_pids}

            if parent_loc_ids:
                quant_domain = [
                    ['product_id', 'in', all_valid_pids],
                    ['location_id', 'child_of', parent_loc_ids],
                ]
                if exclude_loc_ids:
                    quant_domain.append(['location_id', 'not in', exclude_loc_ids])

                groups = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                    'stock.quant', 'read_group',
                    [quant_domain, ['product_id', 'quantity'], ['product_id']])
                for g in groups:
                    if g.get('product_id'):
                        pid_to_qty[g['product_id'][0]] = float(g.get('quantity', 0.0))
            else:
                for ci in range(0, len(all_valid_pids), ODOO_CHUNK):
                    chunk = all_valid_pids[ci:ci + ODOO_CHUNK]
                    stock_data = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                        'product.product', 'read', [chunk], {'fields': [target_field]})
                    for record in stock_data:
                        pid_to_qty[record['id']] = pid_to_qty.get(record['id'], 0.0) + float(record.get(target_field, 0.0))

            nonzero_count = sum(1 for q in pid_to_qty.values() if q > 0)
            log_event('Inventory', 'Info',
                f"Stock fetched: {nonzero_count}/{len(all_valid_pids)} products with qty > 0. "
                f"Parents: {parent_loc_ids}, excluded: {exclude_loc_ids or 'none'}",
                shop_url=shop_url)

            # Step 2: fetch pack info only for products that actually have stock.
            # Products with 0 stock will be synced as 0 regardless of pack units.
            pids_with_stock = [pid for pid, qty in pid_to_qty.items() if qty > 0]
            for ci in range(0, len(pids_with_stock), ODOO_CHUNK):
                chunk = pids_with_stock[ci:ci + ODOO_CHUNK]
                pack_data = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                    'product.product', 'read', [chunk],
                    {'fields': ['sh_is_secondary_unit', 'qty_per_pack']})
                for p in pack_data:
                    pid_to_pack[p['id']] = p

            pid_found_in_odoo = set(all_valid_pids)
            log_event('Inventory', 'Info',
                f"Pack data fetched for {len(pids_with_stock)} in-stock products. "
                f"Ready to sync {len(all_valid_pids)} SKUs.",
                shop_url=shop_url)

        except Exception as e:
            log_event('Inventory', 'Error', f"Odoo pre-fetch failed: {e}", shop_url=shop_url)
            return

        # --- Shopify update loop (no Odoo calls inside) ---
        BATCH_SIZE = 50
        total_batches = max(1, (len(valid_items) + BATCH_SIZE - 1) // BATCH_SIZE)

        for i in range(0, len(valid_items), BATCH_SIZE):
            batch = valid_items[i:i + BATCH_SIZE]
            batch_num = (i // BATCH_SIZE) + 1
            if batch_num == 1 or batch_num % 5 == 0:
                log_event('Inventory', 'Info',
                    f"Batch {batch_num}/{total_batches} — {updates} updates so far.",
                    shop_url=shop_url)

            for sku, pid in batch:
                if pid not in pid_found_in_odoo:
                    continue

                total_qty = pid_to_qty.get(pid, 0.0)

                if total_qty == 0:
                    post_sync_zero_skus.add(sku)

                p_info = pid_to_pack.get(pid, {})
                is_pack = p_info.get('sh_is_secondary_unit', False)
                qty_per_pack = float(p_info.get('qty_per_pack') or 1.0)

                sp_variant = shopify_variants.get(sku)
                if not sp_variant:
                    continue

                final_qty = total_qty
                if is_pack and qty_per_pack > 1.0 and not sku.endswith('-UNIT'):
                    divided = math.floor(total_qty / qty_per_pack)
                    if divided == 0 and total_qty > 0:
                        log_event('Inventory', 'Warning',
                            f"Pack calc gave 0 for {sku} (qty={total_qty}, per_pack={qty_per_pack}) — using raw qty",
                            shop_url=shop_url)
                        final_qty = int(total_qty)
                    else:
                        final_qty = divided

                final_qty = int(final_qty)

                if skip_zero and final_qty <= 0:
                    continue

                current_shopify_qty = int(sp_variant['inventory_quantity'])

                diff = abs(final_qty - current_shopify_qty)
                if diff >= alert_threshold:
                    discrepancy_list.append({
                        'sku': sku, 'odoo': final_qty,
                        'shopify': current_shopify_qty, 'diff': diff
                    })

                if final_qty != current_shopify_qty:
                    try:
                        shopify.InventoryLevel.set(
                            location_id=shopify_location_id,
                            inventory_item_id=sp_variant['inventory_item_id'],
                            available=final_qty
                        )
                        updates += 1
                    except Exception as e:
                        log_event('Inventory', 'Warning', f"Failed to set qty for {sku}: {e}", shop_url=shop_url)

        # Post-loop zero-qty remap: one bulk Odoo query for all zero-qty SKUs.
        # Updates ProductMap so the NEXT sync pushes correct stock to Shopify.
        if post_sync_zero_skus:
            try:
                zero_list = list(post_sync_zero_skus)
                REMAP_CHUNK = 200
                remaps_found = 0
                for ci in range(0, len(zero_list), REMAP_CHUNK):
                    chunk_skus = zero_list[ci:ci + REMAP_CHUNK]
                    remap_domain = [['default_code', 'in', chunk_skus], ['active', '=', True],
                                    [target_field, '>', 0]]
                    if company_id:
                        remap_domain += ['|', ['company_id', '=', company_id], ['company_id', '=', False]]
                    remap_res = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                        'product.product', 'search_read', [remap_domain],
                        {'fields': ['default_code', target_field]})
                    for r in remap_res:
                        sku = r['default_code']
                        new_pid = r['id']
                        old_pid = sku_to_odoo_id.get(sku)
                        if old_pid and new_pid != old_pid:
                            log_event('Inventory', 'Warning',
                                f"Post-sync remap: {sku} {old_pid}→{new_pid} (qty={r[target_field]}). Updating next sync.",
                                shop_url=shop_url)
                            sku_to_odoo_id[sku] = new_pid
                            existing = ProductMap.query.filter_by(shop_url=shop_url, sku=sku).first()
                            if existing:
                                existing.odoo_product_id = new_pid
                            else:
                                db.session.add(ProductMap(shop_url=shop_url, sku=sku,
                                    odoo_product_id=new_pid, shopify_variant_id='0'))
                            remaps_found += 1
                if remaps_found:
                    db.session.commit()
                    log_event('Inventory', 'Warning',
                        f"Post-sync: {remaps_found} ProductMap remaps saved. Next sync will correct stock.",
                        shop_url=shop_url)
            except Exception as e:
                db.session.rollback()
                log_event('Inventory', 'Warning', f"Post-sync zero-qty remap failed: {e}", shop_url=shop_url)

        if discrepancy_list and alert_email:
            send_inventory_alert(shop_url, alert_email, discrepancy_list)

        current_time = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        set_config('last_inventory_sync_success', current_time, shop_url=shop_url)

        # Final Summary Log
        log_event('Inventory', 'Success', f"Sync Complete. Checked {total_shopify} active items. Updated {updates} products.", shop_url=shop_url)


# =========================================================
# SYNC HEALTH TRACKING
# =========================================================

# How often each entity is expected to run (seconds).
# Used by monitor to detect stale entities and re-trigger.
def _entity_intervals(shop_url=None):
    """ENTITY_INTERVALS with the inventory cadence resolved from config, so
    staleness detection and the dashboard countdown follow the real schedule
    rather than a hardcoded 30 minutes."""
    out = dict(ENTITY_INTERVALS)
    if shop_url:
        try:
            out['inventory'] = max(60, min(int(
                get_config('inventory_interval_secs', 1800, shop_url=shop_url) or 1800), 86400))
        except (TypeError, ValueError):
            pass
    return out


ENTITY_INTERVALS = {
    'inventory':    1800,   # 30 min
    'fulfillment':  3600,   # 1 hour
    'cancellation':  300,   # 5 min
    'payment':       600,   # 10 min (no-op unless payment_sync_enabled)
    'return':       3600,   # 1 hour
    'customer':    43200,   # 12 hours
    'product':     86400,   # 24 hours
}

# How long to wait before the monitor considers an entity "stuck" (2x normal interval)
ENTITY_STALE_MULTIPLIER = 2


def run_self_heal(shop_url):
    """Storefront self-heal pass. Repairs products that read as correct in
    Odoo, in the Shopify admin and in every sync log, yet are unbuyable on the
    site, and raises the ones only a human can decide. See
    services/self_heal.py."""
    from services.self_heal import perform_self_heal
    with app.app_context():
        perform_self_heal(shop_url, apply_changes=True)


def run_exclusion_archive(shop_url, old_rules=None):
    """Apply the exclusion rules right now, so a change takes effect on save
    instead of at the next product sync: archive products a rule now matches,
    and (when old_rules is given) bring back products a removed rule released.
    One run per shop at a time (Redis lock), so two quick saves apply in order.
    Logs every outcome: a silent exit is indistinguishable from never running."""
    from services.products import (_archive_excluded_products_in_shopify,
                                   restore_released_products, get_exclusion_rules)
    with app.app_context():
        lock = conn.lock(f"exclusion_apply:{shop_url}", timeout=900, blocking_timeout=900)
        if not lock.acquire():
            log_event('Product Sync', 'Warning',
                      'Exclusion archive: another run is still going, gave up after 15 minutes.', shop_url=shop_url)
            return
        try:
            rules = get_exclusion_rules(shop_url)
            log_event('Product Sync', 'Info',
                      f"Exclusion archive started ({len(rules)} rule(s)).", shop_url=shop_url)
            odoo = get_odoo_connection(shop_url)
            if not odoo:
                log_event('Product Sync', 'Warning',
                          'Exclusion archive: could not connect to Odoo.', shop_url=shop_url)
                return
            n = _archive_excluded_products_in_shopify(shop_url, odoo, rules)
            restored = restore_released_products(shop_url, odoo, old_rules or [], rules) if old_rules else 0
            log_event('Product Sync', 'Info',
                      f"Exclusion archive finished: archived {n} Shopify product(s)"
                      + (f", restored {restored}" if restored else "") + ".",
                      shop_url=shop_url)
        except Exception as e:
            log_event('Product Sync', 'Error', f"Exclusion archive failed: {e}", shop_url=shop_url)
        finally:
            try:
                lock.release()
            except Exception:
                pass


def start_exclusion_apply(shop_url, old_rules):
    """Run the exclusion change at once in this (web) process, so it never waits
    behind long jobs on the single shared worker. Falls back to the fast lane."""
    try:
        threading.Thread(target=run_exclusion_archive, args=(shop_url, old_rules),
                         daemon=True, name=f"exclusion-{shop_url}").start()
    except Exception as e:
        log_event('Settings', 'Warning', f'Exclusion apply thread failed ({e}); queued on the fast lane.',
                  shop_url=shop_url)
        q_critical.enqueue(run_exclusion_archive, shop_url, old_rules, job_timeout=900)


def _update_sync_health(shop_url, entity, success, error=None):
    """Update the SyncHealth row for this shop+entity. Safe to call from any worker."""
    try:
        row = SyncHealth.query.filter_by(shop_url=shop_url, entity=entity).first()
        if not row:
            row = SyncHealth(shop_url=shop_url, entity=entity)
            db.session.add(row)
        row.last_attempt_at = datetime.utcnow()
        if success:
            row.last_success_at = datetime.utcnow()
            row.consecutive_failures = 0
            row.last_error = None
        else:
            row.consecutive_failures = (row.consecutive_failures or 0) + 1
            row.last_error = str(error)[:500] if error else None
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        print(f"SyncHealth update error ({entity}, {shop_url}): {e}")


def _run_with_health(entity, shop_url, fn):
    """
    Calls fn(shop_url) inside an app context, updates SyncHealth on outcome.
    Raises on failure so RQ Retry activates.
    """
    with app.app_context():
        try:
            fn(shop_url)
            _update_sync_health(shop_url, entity, success=True)
        except Exception as e:
            _update_sync_health(shop_url, entity, success=False, error=e)
            raise  # re-raise so RQ retries


# --- Per-entity wrapper jobs (called by scheduler / force_schedule) ---

def run_inventory_sync(shop_url, force_clearance=False):
    """Inventory sync, plus the clearance mirror pass on its OWN cadence.

    Measured on Worthy: inventory takes 34-60s, the clearance pass 3m11s. When
    clearance ran after every inventory sync, dropping the inventory interval
    to 5 minutes would have put the pair at ~80% duty cycle on a single
    worker that also handles orders, fulfilments and cancellations — one slow
    Odoo call and cycles overlap. Inventory is cheap enough to run often;
    clearance is not, and clearance stock does not move minute to minute.
    So clearance is gated on its own interval regardless of how often
    inventory runs. The manual force endpoints pass force_clearance=True, so
    "Force Inventory Sync" still runs both, as before.
    """
    # A second concurrent inventory sync writes the same inventory levels with
    # staler numbers. Harmless at 30-minute spacing, a real race at 5.
    # Short expiry: a deploy that kills a running sync leaves this lock behind,
    # and every stock sync is skipped until it lapses. A run takes ~5 minutes.
    with acquire_distributed_lock(f"inv_sync_{shop_url}", timeout=900) as got:
        if not got:
            with app.app_context():
                log_event('Inventory', 'Info',
                          'Skipped — a previous inventory sync is still running.',
                          shop_url=shop_url)
            return
        return _run_inventory_sync_locked(shop_url, force_clearance)


def _run_inventory_sync_locked(shop_url, force_clearance=False):
    _run_with_health('inventory', shop_url, perform_inventory_sync)
    # Update dashboard timestamp on success (previously done by scheduled_inventory_sync)
    with app.app_context():
        try:
            shop = Shop.query.filter_by(shop_url=shop_url).first()
            if shop:
                shop.last_inventory_sync_success = datetime.utcnow()
                db.session.commit()
        except Exception:
            pass

        # Clearance mirror pass — own cadence (see run_inventory_sync), still
        # fault-isolated so it can never fail inventory health.
        try:
            clr_secs = int(get_config('clearance_interval_secs', 1800, shop_url=shop_url) or 1800)
        except (TypeError, ValueError):
            clr_secs = 1800
        due = force_clearance or not conn.get(f"last_clearance_{shop_url}")
        if due:
            try:
                conn.setex(f"last_clearance_{shop_url}", clr_secs, "done")
                from services.clearance import perform_clearance_sync
                perform_clearance_sync(shop_url)
            except Exception as e:
                log_event('Clearance', 'Error', f"Clearance sync failed: {e}", shop_url=shop_url)

        # Hide-from-storefront (sold out / not yet received), after stock and the
        # clearance pass have settled. Runs while a shop still has products this
        # rule hid, even with both switches off, so switching off releases them.
        try:
            from services.stock_visibility import run_stock_visibility
            run_stock_visibility(shop_url, source='inventory sync')
        except Exception as e:
            log_event('Storefront', 'Error', f"Hide-from-storefront failed: {e}", shop_url=shop_url)


def run_stock_visibility_now(shop_url, dry_run=False, source='apply now'):
    """Dashboard 'Run now' / 'Check first' and switch changes."""
    with app.app_context():
        try:
            from services.stock_visibility import run_stock_visibility
            run_stock_visibility(shop_url, dry_run=dry_run, source=source)
        except Exception as e:
            log_event('Storefront', 'Error', f"Hide-from-storefront {'preview' if dry_run else 'run'} failed: {e}",
                      shop_url=shop_url)


def start_stock_visibility(shop_url, dry_run=False, source='apply now'):
    """Same pattern as start_exclusion_apply: run at once in a web-process
    thread (the single RQ worker may be busy for minutes), queue as fallback."""
    try:
        threading.Thread(target=run_stock_visibility_now, args=(shop_url, dry_run, source),
                         daemon=True, name=f"stockvis-{shop_url}").start()
    except Exception as e:
        log_event('Storefront', 'Warning', f'Hide-from-storefront thread failed ({e}); queued instead.',
                  shop_url=shop_url)
        q_critical.enqueue(run_stock_visibility_now, shop_url, dry_run, source, job_timeout=900)


def run_fulfillment_sync(shop_url):
    _run_with_health('fulfillment', shop_url, sync_odoo_fulfillments)


def run_cancellation_sync(shop_url):
    _run_with_health('cancellation', shop_url, sync_odoo_cancellations)


def run_return_sync(shop_url):
    _run_with_health('return', shop_url, sync_odoo_returns)


def run_payment_sync(shop_url):
    _run_with_health('payment', shop_url, scheduled_payment_sync)


def run_customer_sync(shop_url):
    _run_with_health('customer', shop_url, sync_customers_master)


def run_product_sync(shop_url):
    _run_with_health('product', shop_url, sync_products_master)


def run_clearance_sync(shop_url):
    """Standalone clearance mirror sync (dashboard 'Force Clearance Sync'
    button). Runs ONLY the clearance pass — it reads the existing ProductMap,
    so it does not need a full inventory sync to run first."""
    with app.app_context():
        try:
            from services.clearance import perform_clearance_sync
            perform_clearance_sync(shop_url)
        except Exception as e:
            log_event('Clearance', 'Error', f"Clearance sync failed: {e}", shop_url=shop_url)


def run_clearance_deactivate(shop_url):
    """Standalone job for the dashboard 'Pause Clearance' button — drafts
    every currently-active mirror, restores any base product drafted for
    having only clearance stock, and turns clearance_enabled off. Settings
    are left as-is so re-enabling is a checkbox + Force Sync away."""
    with app.app_context():
        try:
            from services.clearance import deactivate_clearance_mirrors
            deactivate_clearance_mirrors(shop_url)
        except Exception as e:
            log_event('Clearance', 'Error', f"Clearance deactivate failed: {e}", shop_url=shop_url)


def _job_safe(fn):
    """
    Decorator for non-critical background jobs.
    Catches all unhandled exceptions so the job always exits cleanly from RQ's
    perspective — it gets logged to SyncLog but never lands in the failed registry.
    Do NOT use on sync jobs that rely on RQ's retry mechanism (they must raise).
    """
    import functools
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception as e:
            shop_url = args[0] if args else 'System'
            print(f"[SafeJob] {fn.__name__} suppressed error: {e}")
            try:
                with app.app_context():
                    log_event(fn.__name__, 'Error',
                              f"Suppressed job error: {str(e)[:200]}",
                              shop_url=shop_url)
            except Exception:
                pass
    return wrapper


@_job_safe
def sync_health_monitor(shop_url):
    """
    Final safety net: checks that every entity was ATTEMPTED within 2× its expected interval.
    Uses last_attempt_at (not last_success_at) because most service functions swallow exceptions
    internally — so "no exception raised" doesn't mean "succeeded".
    If an entity has not even been attempted in 2× its interval (scheduler missed it, worker died, etc.)
    the monitor re-enqueues it.
    """
    with app.app_context():
        now = datetime.utcnow()
        for entity, interval in _entity_intervals(shop_url).items():
            stale_threshold = interval * ENTITY_STALE_MULTIPLIER
            try:
                row = SyncHealth.query.filter_by(shop_url=shop_url, entity=entity).first()

                # No record at all → entity has never run, trigger it
                if not row or not row.last_attempt_at:
                    _enqueue_entity(entity, shop_url)
                    log_event('Monitor', 'Warning',
                        f"[Monitor] {entity} has never been attempted for {shop_url} — triggering now.",
                        shop_url=shop_url)
                    continue

                seconds_since_attempt = (now - row.last_attempt_at).total_seconds()
                if seconds_since_attempt > stale_threshold:
                    _enqueue_entity(entity, shop_url)
                    log_event('Monitor', 'Warning',
                        f"[Monitor] {entity} stale ({int(seconds_since_attempt/60)}m since last attempt) — re-enqueuing.",
                        shop_url=shop_url)

            except Exception as e:
                print(f"Health monitor check error ({entity}, {shop_url}): {e}")

        # Alert if too many failed orders are piling up
        try:
            failed_count = FailedSyncOrder.query.filter_by(shop_url=shop_url).count()
            if failed_count >= 3:
                log_event('Monitor', 'Warning',
                    f"[Monitor] {failed_count} order(s) in failed retry queue. Check logs for details.",
                    shop_url=shop_url)
        except Exception as e:
            print(f"Failed order pile-up check error: {e}")


def _enqueue_entity(entity, shop_url):
    """Maps an entity name to its wrapper function and enqueues it."""
    retry_fast = Retry(max=3, interval=[300, 900, 1800])   # 5m, 15m, 30m
    retry_slow = Retry(max=3, interval=[600, 1800, 3600])  # 10m, 30m, 1h

    mapping = {
        'inventory':    (q_critical, run_inventory_sync,    600,  retry_fast),
        'fulfillment':  (q_critical, run_fulfillment_sync,  600,  retry_fast),
        'cancellation': (q_critical, run_cancellation_sync, 600,  retry_fast),
        'payment':      (q_critical, run_payment_sync,      600,  retry_fast),
        'return':       (q_critical, run_return_sync,       600,  retry_fast),
        'customer':     (q_default,  run_customer_sync,     3600, retry_slow),
        'product':      (q_default,  run_product_sync,      3600, retry_slow),
    }
    if entity not in mapping:
        return
    queue, fn, timeout, retry = mapping[entity]
    queue.enqueue(fn, shop_url, job_timeout=timeout, retry=retry)

# ==========================================
# SHOPIFY OAUTH ROUTES
# ==========================================
@app.route('/install')
def install():
    """Step 1: Redirect merchant to Shopify Permissions Screen."""
    shop = request.args.get('shop')
    if not shop:
        return "Missing 'shop' parameter. Launch this app from Shopify Admin.", 400
    
    auth_url = (f"https://{shop}/admin/oauth/authorize?"
                f"client_id={SHOPIFY_API_KEY}&"
                f"scope={SCOPES}&"
                f"redirect_uri={APP_URL}/auth/callback")
    return redirect(auth_url)

@app.route('/auth/callback')
def auth_callback():
    shop_url = request.args.get('shop')
    
    # 1. Convert Flask params to a standard dictionary (Fixes HMAC format issues)
    params = dict(request.args)
    
    # 2. Security Check: Validate the request actually came from Shopify
    try:
        if not shopify.Session.validate_params(params):
            return "Auth Failed: Invalid HMAC (Signature Mismatch). Check Client Secret.", 400
    except Exception as e:
        return f"Validation Error: {e}", 400

    # 3. Exchange Code for Token. Requests an EXPIRING offline token
    # (expiring=1) plus refresh token; see shopify_tokens.py. Set
    # SHOPIFY_EXPIRING_OFFLINE_TOKENS=0 to fall back to a non-expiring token.
    if not shop_url or not shopify_tokens.is_valid_shop_domain(shop_url):
        return "Auth Failed: invalid shop domain.", 400
    code = params.get('code')
    if not code:
        return "Auth Failed: missing code.", 400
    try:
        token_payload = shopify_tokens.exchange_code_for_token(shop_url, code)
        if not token_payload.get('access_token'):
            raise shopify_tokens.TokenError("no access_token in response")
    except Exception as e:
        return f"Token Exchange Failed: {e}", 400

    # 4. Save to Database
    existing_shop = Shop.query.filter_by(shop_url=shop_url).first()
    if not existing_shop:
        existing_shop = Shop(shop_url=shop_url)
        db.session.add(existing_shop)
    else:
        existing_shop.is_active = True
    shopify_tokens.store_oauth_token(existing_shop, token_payload)

    db.session.commit()

    # 5. AUTO-CONFIG: Register Webhooks immediately
    automate_webhook_registration(shop_url)
    
    # 6. AUTO-CONFIG: Queue an initial discovery sync
    # ✅ FIX: Use q_default (Master syncs are heavy)
    q_default.enqueue(sync_products_master, shop_url)

    # 7. Redirect to Dashboard
    return redirect(f"https://{shop_url}/admin/apps/{SHOPIFY_API_KEY}")

#Billing 
@app.route('/billing/create')
@require_shopify_session
def create_billing():
    shop_url = request.args.get('shop')
    shopify_shop = shopify.Shop.current()
    raw_plan = shopify_shop.plan_name.lower()
    
    # 1. Bypass check (Dev Stores)
    if any(x in raw_plan for x in ['affiliate', 'staff', 'partner_test', 'trial']):
        return redirect(url_for('home', shop=shop_url))
    
    # 2. Tiered Pricing Logic
    if 'plus' in raw_plan:
        price, display_name = 89.0, "Plus Plan"
    elif 'advanced' in raw_plan:
        price, display_name = 49.0, "Advanced Plan"
    else:
        # This covers 'basic', 'shopify' (standard), and any other paid plans
        price, display_name = 25.0, "Standard Plan"

    charge = shopify.RecurringApplicationCharge.create({
        "name": f"Odoo Connector - {display_name}",
        "price": price,
        "return_url": f"{os.getenv('HOST')}/billing/confirm?shop={shop_url}",
        "test": shop_url in FREE_STORES,  # True only for whitelisted dev/review stores
        "trial_days": 7
    })
    return redirect(charge.confirmation_url)


@app.route('/billing/confirm')
@require_shopify_session
def confirm_billing():
    shop_url = request.args.get('shop')
    charge_id = request.args.get('charge_id')
    
    if not charge_id:
        return redirect(url_for('home', shop=shop_url))

    charge = shopify.RecurringApplicationCharge.find(charge_id)
    
    if charge.activate():
        shop = Shop.query.filter_by(shop_url=shop_url).first()
        if shop:
            shop.charge_id = str(charge_id)
            shop.plan_name = charge.name
            db.session.commit()
        return redirect(url_for('home', shop=shop_url))
    
    return "Billing activation failed. Please contact support.", 400
    

# -----------------------------------------------------------------
# SHOPIFY WEBHOOK RECEIVER
# -----------------------------------------------------------------
# In app.py

def _order_webhook_is_noop(data, shop_url):
    """True when process_order_data would skip this order at its first
    guards: already in ProcessedOrder, or created before sync_start_date.
    Any doubt (missing fields, DB error) returns False so the order is
    processed as before."""
    try:
        order_id = str(data.get('id') or '')
        if order_id and db.session.get(ProcessedOrder, (order_id, shop_url)):
            return True
        created = (data.get('created_at') or '')[:10]
        shop = Shop.query.filter_by(shop_url=shop_url).first()
        start = getattr(shop, 'sync_start_date', None) if shop else None
        if created and start and created < str(start)[:10]:
            return True
    except Exception:
        db.session.rollback()
    return False


@app.route('/webhooks/shopify', methods=['POST'])
def shopify_webhook():
    # ✅ SECURITY: Verify this actually came from Shopify
    raw_body = request.get_data()
    hmac_header = request.headers.get('X-Shopify-Hmac-Sha256')
    if not verify_shopify(raw_body, hmac_header):
        return "Unauthorized", 401

    topic = request.headers.get('X-Shopify-Topic')
    shop_url = request.headers.get('X-Shopify-Shop-Domain')
    data = request.get_json()

    if not shop_url or not data:
        return "Missing data", 400

    # Topics we do not process (inventory_levels/update bursts, products/*)
    # are answered 200 straight away. They used to count toward the rate limit
    # below, so an inventory burst got 429s (Shopify Dev Dashboard "Webhook
    # failures") and could crowd real order webhooks out of the same minute.
    # Stock moved on one item (a sale took the last unit, or stock came back):
    # re-check that one product for the hide-from-storefront rule. Only when the
    # shop has the rule on; skipped while our own inventory sync is pushing
    # levels (its end-of-run pass covers those); one job per item per minute.
    if topic == 'inventory_levels/update':
        try:
            item_id = data.get('inventory_item_id')
            if (item_id and not conn.exists(f"inv_sync_{shop_url}")
                    and (get_config('hide_sold_out_enabled', False, shop_url=shop_url) in (True, 'true')
                         or get_config('hide_not_received_enabled', False, shop_url=shop_url) in (True, 'true'))
                    and conn.set(f"stockvis_wh:{shop_url}:{item_id}", 1, nx=True, ex=60)):
                from services.stock_visibility import check_one_inventory_item
                q_critical.enqueue(check_one_inventory_item, shop_url, item_id, job_timeout=120)
        except Exception as e:
            print(f"stock visibility webhook skipped: {e}")
        return "Inventory noted", 200

    if topic not in HANDLED_WEBHOOK_TOPICS:
        return "Topic ignored", 200

    # orders/updated and orders/paid for an order the worker would skip anyway
    # (already synced to Odoo, or older than the shop's sync start date) are
    # answered here. Marking orders paid in bulk (services/payments.py) fires
    # two of these per order; enqueueing them held up real new orders behind
    # thousands of no-op jobs and tripped the rate limit below.
    if topic in ('orders/updated', 'orders/paid') and _order_webhook_is_noop(data, shop_url):
        return "Already synced", 200

    # Rate limit: max WEBHOOK_RATE_LIMIT handled webhooks per shop per minute
    rate_key = f"wh_rate_{shop_url}"
    wh_count = conn.incr(rate_key)
    if wh_count == 1:
        conn.expire(rate_key, 60)
    if wh_count > WEBHOOK_RATE_LIMIT:
        return "Rate limited", 429

    # 1. Handle Orders (Create, Pay, Update) -> CRITICAL QUEUE
    if topic in ['orders/create', 'orders/updated', 'orders/paid']:
        q_critical.enqueue(
            background_order_sync,
            shop_url,
            data,
            retry=Retry(max=5, interval=[60, 120, 240, 600, 1200]),
            on_failure=order_sync_failed,
        )
        return "Order Received", 200

    # 2. Handle Cancellations -> CRITICAL QUEUE
    elif topic == 'orders/cancelled':
        q_critical.enqueue(
            process_cancellation, 
            data, 
            shop_url,
            retry=Retry(max=5, interval=[60, 120, 240, 600, 1200])
        )
        return "Cancellation Received", 200

    # 3. Handle Refunds -> CRITICAL QUEUE
    elif topic == 'refunds/create':
        q_critical.enqueue(
            background_refund_sync, 
            shop_url, 
            data,
            retry=Retry(max=5, interval=[60, 120, 240, 600, 1200])
        )
        return "Refund Received", 200

    # 4. Handle Products -> DEFAULT QUEUE (Because it's heavy/less urgent)
    elif topic == 'products/create': 
       # q_default.enqueue(background_product_sync, shop_url, data)
        return "Product Received", 200

    return "Topic ignored", 200


@app.route('/webhooks/app_uninstalled', methods=['POST'])
def app_uninstalled():
    """
    Triggered when a merchant deletes the app.
    We mark the shop as inactive to stop background syncs.
    """
    raw_body = request.get_data()
    hmac_header = request.headers.get('X-Shopify-Hmac-Sha256')
    if not verify_shopify(raw_body, hmac_header):
        return "Unauthorized", 401
        
    shop_url = request.headers.get('X-Shopify-Shop-Domain')
    if not shop_url:
        return "OK", 200

    try:
        # Shop.access_token is NOT NULL (models.py): the old code set it to None,
        # the commit raised, and the shop was never deactivated. mark_uninstalled
        # blanks it instead; see services/gdpr.py.
        if gdpr_service.mark_uninstalled(shop_url):
            print(f"Shop uninstalled: {shop_url}. Marked inactive, token cleared.")
        return "OK", 200
    except Exception as e:
        db.session.rollback()
        print(f"Error handling uninstall for {shop_url}: {type(e).__name__}")
        return "Error", 500

@app.route('/', methods=['GET'])
@app.route('/settings', methods=['GET'])
@app.route('/maintenance', methods=['GET'])
def home():
    shop_url = request.args.get('shop')
    if not shop_url: 
        return "No shop provided."
    
    shop = Shop.query.filter_by(shop_url=shop_url).first()
    if not shop: 
        return redirect(url_for('install', shop=shop_url))

    # --- 1. BILLING CHECK ---
    is_free_store = shop_url in FREE_STORES
    
    # We only run the billing logic if they are NOT a white-listed free store
    if not is_free_store and not shop.charge_id:
        try:
            shopify_shop = shopify.Shop.current()
            raw_plan = shopify_shop.plan_name.lower()
            
            # Development stores (affiliate/staff) are free
            is_dev = any(x in raw_plan for x in ['affiliate', 'staff', 'partner_test'])
            
            if not is_dev:
                # This triggers the tiered pricing logic we wrote in /billing/create
                return redirect(url_for('create_billing', shop=shop_url))
        except Exception as e:
            print(f"Billing bypass error: {e}")

    mode = request.args.get('mode')

    # --- 2. SHOW CONNECT FORM (If credentials missing OR user requested edit) ---
    if not shop.odoo_url or not shop.odoo_password or mode == 'connect':
        html = """
        <!DOCTYPE html>
        <html>
        <head>
            <title>Connect Odoo</title>
            <script 
              src="https://cdn.shopify.com/static/frontend/app-bridge-next/latest/app-bridge.js"
              data-api-key="{{ api_key }}"
              data-shop-origin="{{ shop_url }}"
            ></script>
            <style>
                body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; padding: 40px; background: #f4f6f8; }
                .card { background: white; border: 1px solid #dfe3e8; padding: 30px; border-radius: 8px; max-width: 500px; margin: 0 auto; box-shadow: 0 4px 12px rgba(0,0,0,0.05); }
                input { width: 100%; padding: 12px; margin: 8px 0; box-sizing: border-box; border: 1px solid #ccc; border-radius: 4px; }
                button { background: #008060; color: white; border: none; padding: 12px 24px; border-radius: 4px; cursor: pointer; font-size: 16px; margin-top: 15px; width: 100%; font-weight: bold; }
                button:hover { background: #004c3f; }
                label { font-weight: 600; display: block; margin-top: 15px; color: #202223; }
                .back-link { display: block; text-align: center; margin-top: 20px; color: #5c5f62; text-decoration: none; }
                .back-link:hover { text-decoration: underline; }
            </style>
        </head>
        <body>
            <div class="card">
                <h2>🔌 Connect Odoo to Shopify</h2>
                <p style="text-align: center; color: #6d7175;">Update your credentials below.</p>
                <hr style="border: 0; border-top: 1px solid #eee; margin: 20px 0;">
                <form action="/save_settings" method="POST">
                    <input type="hidden" name="shop_url" value="{{ shop_url }}">
                    <label>Odoo URL</label>
                    <input type="text" name="odoo_url" value="{{ odoo_url }}" placeholder="https://..." required>
                    <label>Database Name</label>
                    <input type="text" name="odoo_db" value="{{ odoo_db }}" required>
                    <label>Username (Email)</label>
                    <input type="text" name="odoo_user" value="{{ odoo_user }}" required>
                    <label>Password (Leave empty to keep unchanged)</label>
                    <input type="password" name="odoo_pass" placeholder="••••••••">
                    <button type="submit">Save & Connect</button>
                </form>
                {% if has_creds %}
                <a href="/?shop={{ shop_url }}" class="back-link">← Back to Dashboard</a>
                {% endif %}
            </div>
        </body>
        </html>
        """
        return render_template_string(html, 
            api_key=SHOPIFY_API_KEY, 
            shop_url=shop.shop_url,
            odoo_url=shop.odoo_url or '',
            odoo_db=shop.odoo_db or '',
            odoo_user=shop.odoo_username or '',
            has_creds=(shop.odoo_url is not None)
        )

    # --- 3. SHOW MAIN DASHBOARD (Tabbed Interface) ---
    config = {
        'odoo_url': shop.odoo_url,
        'odoo_db': shop.odoo_db,
        'odoo_username': shop.odoo_username,
        'odoo_company_id': shop.odoo_company_id,
        'charge_id': shop.charge_id,
        'plan_name': shop.plan_name or "Development Store",
        'is_free_store': is_free_store,
        'sync_start_date': shop.sync_start_date,
        'last_inventory_sync_success': shop.last_inventory_sync_success,
        'last_order_sync_success': shop.last_order_sync_success,
        'last_return_sync_success': shop.last_return_sync_success
    }

    settings = AppSetting.query.filter_by(shop_url=shop_url).all()
    for s in settings:
        try:
            config[s.key] = json.loads(s.value)
        except:
            config[s.key] = s.value

    clean_shop = shop_url.replace("https://", "").replace("http://", "").split('/')[0]
    return render_template('dashboard.html', 
                           shop_url=shop_url, 
                           shop_origin=clean_shop, 
                           api_key=SHOPIFY_API_KEY, 
                           config=config)


    
@app.route('/live_logs')
def live_logs():
    shop_url = request.args.get('shop', '')
    return render_template('live_logs.html', shop_url=shop_url)

@app.route('/api/logs/live', methods=['GET'])
def api_live_logs():
    shop_url = request.args.get('shop')
    try:
        # FIX: Filter logs by the current shop OR global system messages
        logs = SyncLog.query.filter(
            (SyncLog.shop_url == shop_url) | (SyncLog.shop_url == 'System')
        ).order_by(SyncLog.timestamp.desc()).limit(500).all()
        
        data = []
        for log in logs:
            msg_type = 'info'
            status_lower = (log.status or '').lower()
            if 'error' in status_lower or 'fail' in status_lower: msg_type = 'error'
            elif 'success' in status_lower: msg_type = 'success'
            elif 'warning' in status_lower or 'skip' in status_lower: msg_type = 'warning'
            
            iso_ts = log.timestamp.isoformat()
            if not iso_ts.endswith('Z'): iso_ts += 'Z'
            
            data.append({
                'id': log.id, 
                'timestamp': iso_ts, 
                'message': f"[{log.entity}] {log.message}", 
                'type': msg_type, 
                'details': log.status
            })
        return jsonify(data)
    except: return jsonify([])


@app.route('/api/odoo/refresh_locations', methods=['GET'])
@require_shopify_session 
def api_refresh_locations():
    shop_url = request.args.get('shop')
    if not shop_url: 
        return jsonify({'error': 'Missing shop param'}), 400

    # 1. Connect to Odoo
    odoo = get_odoo_connection(shop_url)
    if not odoo: 
        return jsonify({'error': 'Could not connect to Odoo'}), 500

    try:
        # 2. Fetch Locations from Odoo
        company_id = get_shop_company_id(shop_url)
        locations = odoo.get_locations(company_id=company_id)

        # 3. Cache them in the Database
        set_config('available_locations', locations, shop_url=shop_url)

        return jsonify({
            "message": f"Success! Found {len(locations)} locations in Odoo.",
            "locations": locations
        })

    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/maintenance/wipe_logs', methods=['GET'])
@require_shopify_session 
def maintenance_wipe_logs():
    """Deletes ALL logs to give a clean slate."""
    with app.app_context():
        try:
            num_deleted = db.session.query(SyncLog).delete()
            db.session.commit()
            return jsonify({"message": f"SUCCESS: Deleted {num_deleted} old log entries."})
        except Exception as e:
            db.session.rollback()
            return jsonify({"error": str(e)})

@app.route('/maintenance/force_tax_all', methods=['GET'])
@require_shopify_session
def force_tax_all():
    shop_url = request.args.get('shop')
    if not setup_shopify_session(shop_url): 
        return jsonify({"error": "Auth Failed"}), 401
    
    count = 0
    # Fetch all customers (250 at a time)
    page = shopify.Customer.find(limit=250)
    
    while page:
        for cust in page:
            # If they are currently exempt, make them taxable
            if cust.tax_exempt is True:
                cust.tax_exempt = False
                cust.save()
                count += 1
        
        if page.has_next_page():
            page = page.next_page()
        else:
            break
            
    log_event('Maintenance', 'Success', f"Force-restored GST collection for {count} customers.", shop_url=shop_url)
    return jsonify({"message": f"Successfully fixed {count} customers. GST is now being collected."})

@app.route('/maintenance/clear_queue', methods=['POST'])
@require_shopify_session
def clear_background_queue():
    """
    Emergency tool to wipe all pending tasks.
    """
    shop_url = request.args.get('shop')
    try:
        # ✅ FIX: Empty BOTH queues
        q_critical.empty()
        q_default.empty()
        
        log_event('System', 'Warning', "All background queues manually cleared.", shop_url=shop_url)
        return jsonify({"message": "Background queues cleared successfully."}), 200
    except Exception as e:
        return jsonify({"error": f"Failed to clear queue: {str(e)}"}), 500
        

@app.route('/maintenance/tombstone_skus', methods=['POST'])
@require_shopify_session
def tombstone_skus():
    """
    Permanently exclude SKUs that have no active Odoo product.
    Sets odoo_product_id=0 so they are skipped by every future sync
    (stale check, unmapped search, and batch loop all skip pid<=0).
    Body: {"skus": ["C0423", "N0080", ...]}
    """
    shop_url = request.args.get('shop')
    if not shop_url:
        return jsonify({"error": "Missing shop parameter"}), 400

    data = request.get_json(silent=True) or {}
    skus = data.get('skus', [])
    if not skus:
        return jsonify({"error": "No SKUs provided"}), 400

    tombstoned = []
    for sku in skus:
        existing = ProductMap.query.filter_by(shop_url=shop_url, sku=sku).first()
        if existing:
            existing.odoo_product_id = 0
        else:
            db.session.add(ProductMap(
                shop_url=shop_url,
                sku=sku,
                odoo_product_id=0,
                shopify_variant_id='0'
            ))
        tombstoned.append(sku)

    db.session.commit()
    log_event('Inventory', 'Warning',
        f"Manually tombstoned {len(tombstoned)} SKUs (no active Odoo product): {tombstoned}",
        shop_url=shop_url)

    return jsonify({
        "tombstoned": tombstoned,
        "message": f"{len(tombstoned)} SKUs will be skipped by all future syncs."
    }), 200


@app.route('/maintenance/kill_inventory_sync', methods=['POST'])
@require_shopify_session
def kill_inventory_sync():
    """
    Kills any active inventory sync jobs for this shop and enqueues a fresh one.
    Uses RQ's send_stop_job_command to signal the worker to abandon the job.
    """
    shop_url = request.args.get('shop')
    if not shop_url:
        return jsonify({"error": "Missing shop parameter"}), 400

    killed = []
    errors = []

    try:
        from rq.job import Job
        from rq.registry import StartedJobRegistry
        registry = StartedJobRegistry(queue=q_critical, connection=conn)
        active_job_ids = registry.get_job_ids()

        for job_id in active_job_ids:
            try:
                job = Job.fetch(job_id, connection=conn)
                args = job.args or []
                if args and args[0] == shop_url and job.func_name and 'inventory' in job.func_name.lower():
                    send_stop_job_command(conn, job_id)
                    killed.append(job_id)
                    log_event('System', 'Warning',
                        f"Killed active inventory sync job {job_id} via admin endpoint.",
                        shop_url=shop_url)
            except Exception as e:
                errors.append(f"{job_id}: {e}")
    except Exception as e:
        return jsonify({"error": f"Failed to inspect active jobs: {e}"}), 500

    # Enqueue a fresh sync. Use run_inventory_sync (not perform_inventory_sync
    # directly) so the chained clearance pass + health tracking also run.
    new_job = q_critical.enqueue(run_inventory_sync, shop_url, True, job_timeout=3600)
    log_event('System', 'Info',
        f"Re-queued inventory sync as job {new_job.get_id()} after killing {len(killed)} active job(s).",
        shop_url=shop_url)

    return jsonify({
        "killed": killed,
        "errors": errors,
        "new_job_id": new_job.get_id(),
        "message": f"Killed {len(killed)} job(s). Fresh sync queued as {new_job.get_id()}."
    }), 200


@app.route('/sync/inventory', methods=['GET'])
@require_shopify_session
def sync_inventory_endpoint():
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400
    
    # Use run_inventory_sync (not perform_inventory_sync directly) so the
    # chained clearance pass + health tracking also run on a manual force.
    job = q_critical.enqueue(run_inventory_sync, shop_url, True, job_timeout=3600)

    return jsonify({"message": f"Full Inventory Sync Queued (Job ID: {job.get_id()})"})


@app.route('/sync/clearance', methods=['GET', 'POST'])
@require_shopify_session
def sync_clearance_endpoint():
    """Run ONLY the clearance mirror pass (no inventory/product/customer sweep)."""
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400

    job = q_critical.enqueue(run_clearance_sync, shop_url, job_timeout=3600)
    return jsonify({"message": f"Clearance Sync Queued (Job ID: {job.get_id()})"})


@app.route('/sync/clearance/deactivate', methods=['GET', 'POST'])
@require_shopify_session
def deactivate_clearance_endpoint():
    """Draft every active clearance mirror, restore any base product hidden
    for it, and disable clearance sync — one click, fully reversible (all
    settings kept; re-enable + sync brings it straight back)."""
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400

    job = q_critical.enqueue(run_clearance_deactivate, shop_url, job_timeout=3600)
    return jsonify({"message": f"Clearance Deactivate Queued (Job ID: {job.get_id()})"})


@app.route('/api/products/search', methods=['GET'])
@require_shopify_session
def search_products_endpoint():
    """Dashboard 'Find SKU by name' lookup — read-only Odoo product search by
    name, so a base SKU can be found without leaving the app (e.g. before
    setting a manual clearance price). Uses the shop's own Odoo connection."""
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400

    q = (request.args.get('q') or '').strip()
    if not q or len(q) < 2:
        return jsonify({"results": []})

    results = search_odoo_products(shop_url, q)
    return jsonify({"results": results})


def _queue_clearance(shop_url):
    q_critical.enqueue(run_clearance_sync, shop_url, job_timeout=3600)


@app.route('/clearance/picks', methods=['GET'])
@require_shopify_session
def list_clearance_picks_endpoint():
    from services import clearance_manual as manual
    shop_url = request.args.get('shop')
    return jsonify({"picks": manual.list_selections(shop_url),
                    "enabled": manual.clearance_enabled(shop_url)})


@app.route('/clearance/picks/collections', methods=['GET'])
@require_shopify_session
def clearance_pick_collections_endpoint():
    from services import clearance_manual as manual
    try:
        return jsonify({"collections": manual.list_collections()})
    except Exception as e:
        return jsonify({"error": f"Could not load collections: {e}"}), 502


@app.route('/clearance/picks/preview', methods=['POST'])
@require_shopify_session
def preview_clearance_picks_endpoint():
    """Read-only: which products match, with stock and best-before."""
    from services import clearance_manual as manual
    data = request.get_json(silent=True) or {}
    mode, value = data.get('mode'), (data.get('value') or '').strip()
    if mode not in ('search', 'collection', 'tag') or len(value) < 2:
        return jsonify({"error": "Choose a collection, or type a tag, name or SKU."}), 400
    try:
        items, capped = manual.preview(request.args.get('shop'), mode, value)
    except Exception as e:
        return jsonify({"error": str(e)}), 502
    return jsonify({"items": items, "capped": capped})


@app.route('/clearance/picks/add', methods=['POST'])
@require_shopify_session
def add_clearance_picks_endpoint():
    from services import clearance_manual as manual
    shop_url = request.args.get('shop')
    if not manual.clearance_enabled(shop_url):
        return jsonify({"error": "Clearance is switched off. Turn it on in Settings first."}), 400
    try:
        added, rejected = manual.add_selections(shop_url, (request.get_json(silent=True) or {}).get('items') or [])
    except Exception as e:
        return jsonify({"error": str(e)}), 502
    if added:
        _queue_clearance(shop_url)
    return jsonify({"added": added, "rejected": rejected,
                    "message": f"{len(added)} added. The store updates in a few minutes."})


@app.route('/clearance/picks/update', methods=['POST'])
@require_shopify_session
def update_clearance_pick_endpoint():
    from services import clearance_manual as manual
    shop_url = request.args.get('shop')
    data = request.get_json(silent=True) or {}
    if not manual.set_pct(shop_url, data.get('sku'), data.get('pct')):
        return jsonify({"error": "Discount must be between 1 and 90."}), 400
    _queue_clearance(shop_url)
    return jsonify({"message": "Discount saved. The store updates in a few minutes."})


@app.route('/clearance/picks/remove', methods=['POST'])
@require_shopify_session
def remove_clearance_pick_endpoint():
    from services import clearance_manual as manual
    shop_url = request.args.get('shop')
    if not manual.remove_selection(shop_url, (request.get_json(silent=True) or {}).get('sku')):
        return jsonify({"error": "Not found."}), 404
    _queue_clearance(shop_url)
    return jsonify({"message": "Removed. The normal listing comes back in a few minutes."})


@app.route('/clearance/manual_prices', methods=['GET'])
@require_shopify_session
def list_clearance_manual_prices_endpoint():
    """Dashboard 'Active Manual Overrides' list — lets the merchant see every
    SKU currently pinned to a hand-set price, since the SKU/price boxes clear
    after each Apply and setting many overrides in a row is easy to lose
    track of otherwise."""
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400

    from services.clearance import list_manual_price_overrides
    return jsonify({"overrides": list_manual_price_overrides(shop_url)})


@app.route('/clearance/manual_price', methods=['POST'])
@require_shopify_session
def set_clearance_manual_price_endpoint():
    """Dashboard 'Manual Price Override' control. Sets or clears (price
    omitted/blank) a per-SKU price that overrides the tiered discount, and
    applies it to Shopify immediately — independent of clearance_enabled, so
    it works even while the rest of clearance is paused. Runs inline (single
    Shopify call, not a full sync) so the dashboard gets an immediate result."""
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400

    data = request.get_json(silent=True) or {}
    base_sku = (data.get('base_sku') or '').strip()
    if not base_sku:
        return jsonify({"error": "Missing base_sku"}), 400

    raw_price = data.get('price')
    price = None
    if raw_price not in (None, ''):
        try:
            price = float(raw_price)
        except (TypeError, ValueError):
            return jsonify({"error": "Invalid price"}), 400

    from services.clearance import set_manual_price
    ok, message = set_manual_price(shop_url, base_sku, price)
    return jsonify({"ok": ok, "message": message}), (200 if ok else 400)


def task_force_name_repair(shop_url):
    """
    ONE-TIME REPAIR (PAGINATED): 
    1. Removes "." from Last Names.
    2. Applies Group/Site logic.
    3. AUTOMATICALLY DELETES individual contacts unless whitelisted.
    4. PAGINATION: Processes 1,000 records at a time to prevent memory crashes.
    """
    with app.app_context():
        odoo = get_odoo_connection(shop_url)
        if not odoo or not setup_shopify_session(shop_url): return

        company_id = get_shop_company_id(shop_url)
        
        # Config
        raw_groups = get_config('group_companies_list', '', shop_url=shop_url)
        group_whitelist = [g.strip().lower() for g in raw_groups.split(',') if g.strip()]

        log_event('Repair', 'Info', f"Starting Paginated Repair. Whitelist: {group_whitelist}", shop_url=shop_url)

        # Domain
        domain = [['active', '=', True], ['type', '!=', 'private']]
        if company_id: domain.append(['company_id', '=', int(company_id)])

        # --- PAGINATION LOOP ---
        limit = 1000
        offset = 0
        total_processed = 0
        deleted_count = 0
        fixed_count = 0
        
        while True:
            try:
                # Fetch Batch
                customers = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                    'res.partner', 'search_read', [domain], 
                    {'fields': ['id', 'name', 'email', 'parent_id'], 'limit': limit, 'offset': offset}
                )
            except Exception as e:
                log_event('Repair', 'Error', f"Fetch Error at offset {offset}: {e}", shop_url=shop_url)
                break

            if not customers:
                break # No more records

            for p in customers:
                email = p.get('email')
                if not email or "@" not in email: continue

                parent_info = p.get('parent_id')
                
                # --- LOGIC: SHOULD THIS EXIST IN SHOPIFY? ---
                should_exist = True
                if parent_info:
                    parent_name = parent_info[1]
                    is_whitelisted = any(g in parent_name.lower() for g in group_whitelist)
                    if not is_whitelisted:
                        should_exist = False # It's an unwanted contact

                # --- EXECUTE ---
                try:
                    results = shopify.Customer.search(query=f"email:{email}")
                    
                    if not should_exist:
                        # DELETE
                        if results:
                            for cust in results:
                                cust.destroy()
                                deleted_count += 1
                                log_event('Repair', 'Warning', f"🗑️ Deleted: {email}", shop_url=shop_url)
                        continue 

                    # UPDATE
                    if results:
                        cust = results[0]
                        final_display_name = p.get('name') 
                        if parent_info:
                            final_display_name = p.get('name') # Use Child Name
                        else:
                            final_display_name = p.get('name') 

                        new_first_name = final_display_name
                        new_last_name = "" # Empty string

                        if cust.first_name != new_first_name or cust.last_name != new_last_name:
                            cust.first_name = new_first_name
                            cust.last_name = new_last_name
                            cust.save()
                            fixed_count += 1
                            
                except Exception as e:
                    print(f"Repair Error {email}: {e}")

            # Prepare for next batch
            offset += limit
            total_processed += len(customers)
            log_event('Repair', 'Info', f"Batch Done. Processed: {total_processed}, Fixed: {fixed_count}, Deleted: {deleted_count}...", shop_url=shop_url)

        log_event('Repair', 'Success', f"Job Complete. Scanned {total_processed}. Fixed {fixed_count}. Deleted {deleted_count}.", shop_url=shop_url)


# --- ROUTES FOR MANUAL TOOLS ---

@app.route('/maintenance/force_name_repair', methods=['GET'])
@require_shopify_session
def trigger_name_repair():
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400
    
    # SLOW LANE
    q_default.enqueue(task_force_name_repair, shop_url, job_timeout=1800)
    
    return jsonify({"message": "Global Name Repair Queued. Check Live Logs."})

@app.route('/maintenance/purge_junk', methods=['GET'])
@require_shopify_session
def trigger_purge():
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400
    
    # SLOW LANE
    q_default.enqueue(emergency_purge_junk_products, shop_url, job_timeout=600)
    return jsonify({"message": "Emergency Purge Queued."})

@app.route('/sync/images/manual', methods=['GET'])
@require_shopify_session  
def trigger_manual_image_sync():
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400
    
    # SLOW LANE (Images take a long time)
    q_default.enqueue(sync_images_only_manual, shop_url, job_timeout=1800)
    return jsonify({"message": "Image Sync Queued."})

@app.route('/maintenance/diagnose_categories', methods=['GET'])
@require_shopify_session
def trigger_diagnose():
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400
    
    # SLOW LANE
    q_default.enqueue(check_for_corrupted_categories, shop_url, job_timeout=300)
    return jsonify({"message": "Diagnostic Queued."})


@app.route('/maintenance/stock_check', methods=['GET'])
def maintenance_stock_check():
    """
    Open in browser: /maintenance/stock_check?token=TOKEN&shop=vjtrading.myshopify.com&sku=C0100
    No Shopify session needed — Odoo-only query.
    Protected by MAINTENANCE_SECRET env var.
    """
    token = request.args.get('token', '')
    expected = os.getenv('MAINTENANCE_SECRET', '')
    if not expected or token != expected:
        return "Forbidden", 403

    shop_url = request.args.get('shop')
    sku = request.args.get('sku')
    if not shop_url or not sku:
        return "Usage: ?token=X&shop=vjtrading.myshopify.com&sku=C0100", 400

    odoo = get_odoo_connection(shop_url)
    if not odoo:
        return f"Odoo connection failed for {shop_url}", 500

    lines = [f"=== Stock Check: {sku} on {shop_url} ===\n"]
    try:
        # Find all product.product with this SKU
        prods = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
            'product.product', 'search_read',
            [[['default_code', '=', sku]]],
            {'fields': ['id', 'name', 'default_code', 'active', 'qty_available',
                        'virtual_available', 'sh_is_secondary_unit', 'qty_per_pack',
                        'product_tmpl_id', 'company_id']})

        if not prods:
            lines.append(f"No product.product found with default_code='{sku}'")
        else:
            for p in prods:
                tmpl = p.get('product_tmpl_id', [None, ''])
                company = p.get('company_id', [None, ''])
                lines.append(
                    f"product.product ID={p['id']}  active={p['active']}  name={p['name']}\n"
                    f"  template_id={tmpl[0]}  company={company}\n"
                    f"  qty_available={p['qty_available']}  virtual_available={p['virtual_available']}\n"
                    f"  sh_is_secondary_unit={p.get('sh_is_secondary_unit')}  qty_per_pack={p.get('qty_per_pack')}\n"
                )

            # All variants under same template
            tmpl_id = prods[0]['product_tmpl_id'][0] if prods[0].get('product_tmpl_id') else None
            if tmpl_id:
                lines.append(f"\n=== All variants under template {tmpl_id} ===")
                variants = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                    'product.product', 'search_read',
                    [[['product_tmpl_id', '=', tmpl_id]]],
                    {'fields': ['id', 'name', 'default_code', 'active',
                                'qty_available', 'sh_is_secondary_unit', 'qty_per_pack']})
                for v in variants:
                    lines.append(
                        f"  ID={v['id']}  sku={v['default_code']}  active={v['active']}  "
                        f"qty_available={v['qty_available']}  "
                        f"is_secondary={v.get('sh_is_secondary_unit')}  per_pack={v.get('qty_per_pack')}"
                    )

            # Raw stock.quant for the mapped product
            pid = prods[0]['id']
            lines.append(f"\n=== stock.quant for product.product {pid} ===")
            quants = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                'stock.quant', 'search_read',
                [[['product_id', '=', pid]]],
                {'fields': ['location_id', 'quantity', 'reserved_quantity', 'lot_id']})
            if not quants:
                lines.append("  (no quant rows — stock is on a different variant or location)")
            for q in quants:
                loc = q.get('location_id', [None, ''])
                lot = q.get('lot_id', [None, ''])
                lines.append(
                    f"  location={loc[1]}  qty={q['quantity']}  reserved={q['reserved_quantity']}  lot={lot[1] if lot[0] else '-'}"
                )

            # Quants for ALL variants of this template
            if tmpl_id:
                all_ids = [v['id'] for v in variants]
                lines.append(f"\n=== stock.quant totals for all variants under template {tmpl_id} ===")
                if all_ids:
                    tmpl_quants = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                        'stock.quant', 'read_group',
                        [[['product_id', 'in', all_ids]],
                         ['product_id', 'quantity', 'reserved_quantity'],
                         ['product_id']])
                    if not tmpl_quants:
                        lines.append("  (no quant rows for any variant under this template)")
                    for tq in tmpl_quants:
                        lines.append(
                            f"  product_id={tq['product_id']}  total_qty={tq['quantity']}  reserved={tq['reserved_quantity']}"
                        )

    except Exception as e:
        lines.append(f"\nERROR: {e}")

    return "<pre>" + "\n".join(lines) + "</pre>", 200


@app.route('/maintenance/fix_variants', methods=['POST'])
@require_shopify_session
def trigger_fix_variants():
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400
    
    # Imports inside the function to avoid circular errors
    from services.products import fix_variant_mess_task 
    from models import Shop
    from utils import q_default
    
    # 1. Fetch Company ID safely from DB
    shop = Shop.query.filter_by(shop_url=shop_url).first()
    if not shop or not shop.odoo_company_id:
        return jsonify({"error": "No Odoo Company configured. Please save Settings."}), 400
    
    # 2. Enqueue the task, passing the Company ID explicitly
    q_default.enqueue(fix_variant_mess_task, shop_url, shop.odoo_company_id, job_timeout=3600)
    
    return jsonify({"message": "Strict Variant Repair Queued."})


@app.route('/maintenance/reset_webhooks', methods=['GET'])
@require_shopify_session
def reset_webhooks():
    """
    NUCLEAR RESET: Deletes ALL existing webhooks then recreates them fresh.
    Use this when Shopify has paused/failed delivery on existing subscriptions.
    """
    shop_url = request.args.get('shop')
    if not setup_shopify_session(shop_url):
        return jsonify({"error": "Auth failed"}), 401

    app_host = os.getenv('HOST')
    if not app_host:
        return jsonify({"error": "HOST env var missing"}), 500

    target_address = f"{app_host}/webhooks/shopify"

    required_topics = [
        'orders/create',
        'orders/updated',
        'orders/paid',
        'orders/cancelled',
        'products/create',
        'refunds/create',
        'inventory_levels/update'
    ]

    deleted = []
    created = []
    errors = []

    # Step 1: Delete ALL existing webhooks
    try:
        existing_hooks = shopify.Webhook.find()
        for hook in existing_hooks:
            try:
                deleted.append(f"{hook.topic} → {hook.address}")
                hook.destroy()
            except Exception as e:
                errors.append(f"Delete error {hook.topic}: {str(e)}")
    except Exception as e:
        errors.append(f"Fetch error: {str(e)}")

    # Step 2: Recreate all required webhooks fresh
    for topic in required_topics:
        new_hook = shopify.Webhook()
        new_hook.topic = topic
        new_hook.address = target_address
        new_hook.format = 'json'
        try:
            if new_hook.save():
                created.append(f"✅ {topic} → {target_address}")
            else:
                errors.append(f"❌ Failed {topic}: {new_hook.errors.full_messages()}")
        except Exception as e:
            errors.append(f"❌ Error {topic}: {str(e)}")

    return jsonify({
        "message": "Webhook Reset Complete",
        "deleted": deleted,
        "created": created,
        "errors": errors,
        "target_address": target_address
    })


@app.route('/maintenance/register_webhooks', methods=['GET'])
@require_shopify_session
def register_webhooks_manual():
    """
    Force delete-and-recreate all required webhooks.
    No longer skips existing — always destroys and recreates to clear Shopify paused state.
    """
    shop_url = request.args.get('shop')
    if not setup_shopify_session(shop_url):
        return jsonify({"error": "Auth failed"}), 401

    app_host = os.getenv('HOST') 
    if not app_host:
        return jsonify({"error": "HOST env var missing"}), 500

    target_address = f"{app_host}/webhooks/shopify"
    uninstall_address = f"{app_host}/webhooks/app_uninstalled"

    required_topics = [
        'orders/create',
        'orders/updated',
        'orders/paid',
        'orders/cancelled',
        'products/create',
        'refunds/create',
        'inventory_levels/update',
        'app/uninstalled',
    ]
    # app/uninstalled has its own receiver; everything else goes to the general one.
    topic_address = {'app/uninstalled': uninstall_address}

    results = []
    try:
        existing_hooks = shopify.Webhook.find()
    except Exception as e:
        return jsonify({"error": f"Could not fetch webhooks from Shopify: {str(e)}"}), 500

    for topic in required_topics:
        # Always destroy existing and recreate — clears any Shopify paused/failed state
        match = next((h for h in existing_hooks if h.topic == topic), None)
        if match:
            try:
                match.destroy()
                results.append(f"🗑️ Deleted old {topic}")
            except Exception as e:
                results.append(f"⚠️ Could not delete {topic}: {str(e)}")

        address = topic_address.get(topic, target_address)
        new_hook = shopify.Webhook()
        new_hook.topic = topic
        new_hook.address = address
        new_hook.format = 'json'
        try:
            if new_hook.save():
                results.append(f"✅ Created {topic} → {address}")
            else:
                results.append(f"❌ Failed {topic}: {new_hook.errors.full_messages()}")
        except Exception as e:
            results.append(f"❌ Error {topic}: {str(e)}")

    return jsonify({"message": "Webhook Registration Complete", "details": results})


def run_ai_report_job():
    """
    RQ-safe wrapper for the AI daily report.
    Defined in app.py so RQ workers can always resolve it — avoids the
    services package attribute resolution issue with string-path enqueueing.
    """
    from services.ai_report import _run_report
    with app.app_context():
        _run_report()


@app.route('/maintenance/send_ai_report', methods=['POST'])
@require_shopify_session
def send_ai_report_now():
    conn.delete("last_ai_daily_report")  # clear TTL so scheduler doesn't skip next auto-run
    q_default.enqueue(run_ai_report_job, job_timeout=120)
    return jsonify({'message': 'AI health report queued — check your email in ~30 seconds.'})


@app.route('/maintenance/force_schedule', methods=['GET'])
@require_shopify_session
def force_schedule():
    """
    Force-fires all scheduled sync jobs immediately for a shop, bypassing Redis TTL keys.
    Use when inventory/products/customers are stuck and not syncing.
    """
    shop_url = request.args.get('shop')
    if not shop_url:
        return jsonify({"error": "Missing shop parameter"}), 400

    queued = []
    errors = []

    try:
        # Clear stuck Redis TTL keys so scheduler picks them up again too
        keys_to_clear = [
            f"last_inv_{shop_url}",
            f"last_ful_{shop_url}",
            f"last_cancel_{shop_url}",
            f"last_ret_sync_{shop_url}",
            f"last_cust_sync_{shop_url}",
            f"last_prod_sync_{shop_url}",
            f"last_log_flush_{shop_url}",
            f"last_failed_order_retry_{shop_url}",
            f"last_order_poll_{shop_url}",
            f"last_webhook_check_{shop_url}",
            f"last_health_monitor_{shop_url}",
        ]
        for key in keys_to_clear:
            conn.delete(key)

        retry_fast = Retry(max=3, interval=[300, 900, 1800])
        retry_slow = Retry(max=3, interval=[600, 1800, 3600])

        q_critical.enqueue(run_inventory_sync, shop_url, job_timeout=3600, retry=retry_fast)
        queued.append("✅ Inventory Sync")

        q_critical.enqueue(run_cancellation_sync, shop_url, job_timeout=600, retry=retry_fast)
        queued.append("✅ Cancellation Sync")

        q_critical.enqueue(run_fulfillment_sync, shop_url, job_timeout=600, retry=retry_fast)
        queued.append("✅ Fulfillment Sync")

        q_critical.enqueue(run_return_sync, shop_url, job_timeout=600, retry=retry_fast)
        queued.append("✅ Returns Sync")

        q_default.enqueue(run_customer_sync, shop_url, job_timeout=3600, retry=retry_slow)
        queued.append("✅ Customer Sync")

        q_default.enqueue(run_product_sync, shop_url, job_timeout=3600, retry=retry_slow)
        queued.append("✅ Product Sync")

        q_default.enqueue(sync_health_monitor, shop_url, job_timeout=120)
        queued.append("✅ Health Monitor")

        conn.delete(f"last_self_heal_{shop_url}")
        q_default.enqueue(run_self_heal, shop_url, job_timeout=1800, retry=retry_slow)
        queued.append("✅ Storefront Self-Heal")

    except Exception as e:
        errors.append(f"Error: {str(e)}")

    return jsonify({
        "message": "Force Schedule Complete — all jobs enqueued",
        "queued": queued,
        "redis_keys_cleared": keys_to_clear,
        "errors": errors
    })


@app.route('/ping')
def ping():
    """Render health check — must stay fast and unauthenticated."""
    return 'pong', 200


@app.route('/health', methods=['GET'])
@require_shopify_session
def health_check():
    """
    Quick health check: Redis, queue depths, worker status, scheduled job timing.
    """
    shop_url = request.args.get('shop', '')
    status = {}

    # Redis
    try:
        conn.ping()
        status['redis'] = '✅ Connected'
        q_crit_len = len(q_critical)
        q_def_len = len(q_default)
        status['queue_critical_depth'] = q_crit_len
        status['queue_default_depth'] = q_def_len
        status['queue_critical_failed'] = q_critical.failed_job_registry.count
        status['queue_default_failed'] = q_default.failed_job_registry.count
    except Exception as e:
        status['redis'] = f'❌ Error: {str(e)}'

    # Scheduled job TTL status for shop
    if shop_url:
        def ttl(key):
            v = conn.ttl(key)
            if v == -2: return "key missing (will run next cycle)"
            if v == -1: return "no expiry set (stuck!)"
            return f"{v}s remaining"

        status['schedule_status'] = {
            'inventory':    ttl(f"last_inv_{shop_url}"),
            'fulfillment':  ttl(f"last_ful_{shop_url}"),
            'cancellation': ttl(f"last_cancel_{shop_url}"),
            'payments':     ttl(f"last_pay_sync_{shop_url}"),
            'returns':      ttl(f"last_ret_sync_{shop_url}"),
            'customers':    ttl(f"last_cust_sync_{shop_url}"),
            'products':     ttl(f"last_prod_sync_{shop_url}"),
        }

    # Webhook endpoint reachable
    status['webhook_url'] = f"{os.getenv('HOST', 'HOST_NOT_SET')}/webhooks/shopify"
    status['web_service'] = '✅ Up'

    return jsonify(status)


@app.route('/maintenance/clear_product_map', methods=['GET', 'POST'])
@require_shopify_session 
def clear_product_map():
    shop_url = request.args.get('shop')
    if not shop_url:
        return jsonify({"error": "Missing shop parameter"}), 400
        
    try:
        with app.app_context():
            ProductMap.query.filter_by(shop_url=shop_url).delete()
            db.session.commit()
            
        log_event('Maintenance', 'Success', "Product ID map cleared. Next sync will re-link all items.", shop_url=shop_url)
        return jsonify({"message": "Product map cleared successfully."})
    except Exception as e:
        db.session.rollback() # Always rollback on error
        return jsonify({"error": str(e)}), 500

@app.route('/sync/fulfillments', methods=['GET'])
@require_shopify_session 
def trigger_fulfillment_sync():
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400

    # 1. IMMEDIATE LOG: Confirm button click
    log_event('Fulfillment', 'Info', "Manual fulfillment sync triggered.", shop_url=shop_url)

    # FAST LANE (Fulfillments are critical/fast)
    q_critical.enqueue(sync_odoo_fulfillments, shop_url, job_timeout=600)
    return jsonify({"message": "Started checking for shipments (Queued)."})

@app.route('/sync/payments', methods=['GET'])
@require_shopify_session
def trigger_payment_sync():
    """Manual payment sync. ?dry_run=1 reads both sides and logs what it
    would mark paid, without writing to Shopify."""
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400
    dry_run = request.args.get('dry_run') in ('1', 'true', 'yes')
    log_event('Payment Sync', 'Info',
              f"Manual payment sync triggered{' (dry run)' if dry_run else ''}.",
              shop_url=shop_url)
    q_critical.enqueue(sync_odoo_payments, shop_url, not dry_run, job_timeout=600)
    return jsonify({"message": "Started checking Odoo for paid orders (Queued)."})

@app.route('/sync/cancellations', methods=['GET'])
@require_shopify_session
def trigger_cancellation_sync():
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400
    
    # 1. IMMEDIATE LOG: Confirm button click
    log_event('Order Cancel', 'Info', "Manual cancellation sync triggered.", shop_url=shop_url)
    
    # Critical Queue (Fast)
    q_critical.enqueue(sync_odoo_cancellations, shop_url, job_timeout=600)
    return jsonify({"message": "Odoo Cancellation Sync Queued"})

@app.route('/sync/returns', methods=['GET'])
@require_shopify_session 
def trigger_return_sync():
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400
    
    # 1. IMMEDIATE LOG: Confirm button click
    log_event('Return Sync', 'Info', "Manual return sync triggered.", shop_url=shop_url)
    
    # Critical Queue (Fast)
    q_critical.enqueue(sync_odoo_returns, shop_url, job_timeout=600)
    return jsonify({"message": "Odoo Return Sync Queued"})

@app.route('/sync/categories/run_initial_import', methods=['GET'])
@require_shopify_session   
def run_initial_category_import():
    shop_url = request.args.get('shop')
    if not shop_url: return jsonify({"error": "Missing shop parameter"}), 400

    # SLOW LANE
    q_default.enqueue(sync_categories_only, shop_url, job_timeout=600)
    return jsonify({"message": "Category Sync Job Queued"})


@app.route('/sync/products/force_catchup', methods=['POST'])
@require_shopify_session
def trigger_force_catchup():
    """All-Time catch-up scan — finds and re-syncs unmapped products."""
    shop_url = request.args.get('shop')
    if not shop_url:
        return jsonify({"error": "Missing shop parameter"}), 400
    from services.products import sync_missing_new_products
    job = q_default.enqueue(sync_missing_new_products, shop_url, job_timeout=3600)
    return jsonify({"message": f"Map Repair queued — scanning all products for missing IDs (Job: {job.get_id()})"})


@app.route('/sync/products/new', methods=['POST'])
@require_shopify_session
def trigger_new_products():
    """Fast scan for Odoo products missing from Shopify, uploaded on the fast lane."""
    shop_url = request.args.get('shop')
    if not shop_url:
        return jsonify({"error": "Missing shop parameter"}), 400
    from services.products import queue_new_products_fast
    result = queue_new_products_fast(shop_url)
    return jsonify(result), (200 if result.get('ok') else 502)


# --- 3. UPDATED ROUTE: Master Sync ---
@app.route('/sync/products/master', methods=['POST'])
@require_shopify_session
def trigger_master_sync():
    shop_url = request.args.get('shop') 
    if not shop_url: return jsonify({"message": "Error: Missing shop parameter"}), 400

    # SLOW LANE (This is the heavy one!)
    job = q_default.enqueue(sync_products_master, shop_url, job_timeout=1200)
    
    return jsonify({"message": f"Started Sync for {shop_url} (Job ID: {job.get_id()})"})

@app.route('/sync/products/full_catalog', methods=['POST'])
@require_shopify_session
def trigger_full_catalog_sync():
    shop_url = request.args.get('shop') 
    if not shop_url: return jsonify({"message": "Error: Missing shop parameter"}), 400

    from services.products import sync_all_products_absolute_master
    # SLOW LANE (This is a massive job!)
    job = q_default.enqueue(sync_all_products_absolute_master, shop_url, job_timeout=3600)
    
    return jsonify({"message": f"Full Catalog Resync Queued. This will take a while. (Job: {job.get_id()})"})

@app.route('/sync/customers/master', methods=['POST'])
@require_shopify_session
def trigger_customer_master_sync():
    shop_url = request.args.get('shop')
    
    # SLOW LANE
    job = q_default.enqueue(sync_customers_master, shop_url, job_timeout=3600)
    return jsonify({"message": f"Customer Sync Queued (ID: {job.get_id()})"})

@app.route('/sync/customers/full_catalog', methods=['POST'])
@require_shopify_session
def trigger_full_customer_sync():
    shop_url = request.args.get('shop') 
    if not shop_url: return jsonify({"message": "Error: Missing shop parameter"}), 400

    from services.customers import sync_all_customers_absolute_master
    job = q_default.enqueue(sync_all_customers_absolute_master, shop_url, job_timeout=3600)
    
    return jsonify({"message": f"Full Customer Resync Queued. This will take a while. (Job: {job.get_id()})"})

@app.route('/sync/products/archive_duplicates', methods=['POST'])
@require_shopify_session
def trigger_duplicate_scan():
    shop_url = request.args.get('shop')
    
    # SLOW LANE
    job = q_default.enqueue(archive_shopify_duplicates, shop_url, job_timeout=1200)
    return jsonify({"message": f"Duplicate Scan Queued (ID: {job.get_id()})"})
    

@app.route('/sync/orders/manual', methods=['GET'])
@require_shopify_session
def manual_order_fetch():
    shop_url = request.args.get('shop')
    
    # 1. Setup Connections
    if not setup_shopify_session(shop_url): 
        return jsonify({"orders": [], "error": "Auth Failed: Could not refresh session"})
    
    odoo = get_odoo_connection(shop_url)
    if not odoo:
        return jsonify({"orders": [], "error": "Could not connect to Odoo"})

    # --- FIX: Get Company ID ---
    company_id = get_shop_company_id(shop_url)
    
    # 2. Fetch Recent Shopify Orders
    try:
        orders = shopify.Order.find(limit=50, status='any')
    except Exception as e:
        return jsonify({"orders": [], "error": f"API Error: {str(e)}"})
    
    mapped_orders = []
    for o in orders:
        status = "Not Synced"
        try:
            # Smart Search Logic
            client_ref = f"ONLINE_{o.name}"
            plain_name = o.name
            
            # --- FIX: Strict Company Domain ---
            # Search for the order refs AND ensure it belongs to THIS company
            domain = [
                '|', '|', '|',
                ['client_order_ref', '=', client_ref],
                ['client_order_ref', '=', plain_name],
                ['origin', '=', client_ref],
                ['origin', '=', plain_name]
            ]
            
            if company_id:
                domain.append(['company_id', '=', int(company_id)])
            
            exists = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password, 
                'sale.order', 'search', [domain])
            
            if exists: status = "Synced"

        except Exception as e: 
            print(f"Check Error: {e}")
        
        if getattr(o, 'cancelled_at', None): status = "Cancelled"
        
        mapped_orders.append({
            'id': o.id, 
            'name': o.name, 
            'date': o.created_at, 
            'total': o.total_price, 
            'odoo_status': status
        })
        
    return jsonify({"orders": mapped_orders})
    

from urllib.parse import urlparse, parse_qs # Import at top if missing

@app.route('/sync/orders/import_batch', methods=['POST'])
@require_shopify_session
def import_selected_orders():
    # 1. Get data from JSON body
    data = request.json
    ids = data.get('order_ids', [])
    
    # --- ROBUST SHOP RETRIEVAL ---
    # 1. Try URL Query Param
    shop_url = request.args.get('shop')
    
    # 2. Try JSON Body
    if not shop_url and data:
        shop_url = data.get('shop') or data.get('shop_url')

    # 3. Try Referer Header (The "Current Page" URL)
    if not shop_url:
        referer = request.headers.get("Referer")
        if referer:
            try:
                parsed = urlparse(referer)
                params = parse_qs(parsed.query)
                if 'shop' in params:
                    shop_url = params['shop'][0]
            except: pass

    # 4. Fail if still missing
    if not shop_url:
        return jsonify({"message": "Error: Missing shop parameter. Please reload the page."}), 400

    # 5. Setup Shopify Session
    if not setup_shopify_session(shop_url):
        return jsonify({"message": "Auth Failed: Could not refresh session"}), 401

    odoo = get_odoo_connection(shop_url)
    if not odoo:
        return jsonify({"message": "Odoo connection failed"}), 500

    synced = 0
    log_event('System', 'Info', f"Manual Trigger: Importing {len(ids)} orders...", shop_url=shop_url)

    for oid in ids:
        try:
            # 6. Fetch Order
            order = shopify.Order.find(oid)
            
            # 7. Process
            result = process_order_data(order.to_dict(), odoo, shop_url=shop_url)
            
            if isinstance(result, tuple):
                success = result[0]
            else:
                success = result
                
            if success: synced += 1
            
        except Exception as e:
            print(f"Error importing order {oid}: {e}")
            log_event('System', 'Error', f"Import failed for order {oid}: {str(e)}", shop_url=shop_url)

    return jsonify({"message": f"Batch Complete. Synced: {synced}"})

@app.route('/sync/orders/sync_by_name', methods=['POST'])
@require_shopify_session
def sync_order_by_name():
    data = request.json
    order_name = data.get('order_name', '').strip()
    shop_url = data.get('shop_url')

    if not order_name:
        return jsonify({"message": "Error: No order number provided"}), 400

    # Ensure it has the # prefix
    if not order_name.startswith('#'):
        order_name = f"#{order_name}"

    if not setup_shopify_session(shop_url):
        return jsonify({"message": "Auth Failed"}), 401

    odoo = get_odoo_connection(shop_url)
    if not odoo:
        return jsonify({"message": "Odoo connection failed"}), 500

    try:
        orders = shopify.Order.find(name=order_name, status='any')
        if not orders:
            return jsonify({"message": f"Order {order_name} not found in Shopify"})
        
        order = orders[0]
        result = process_order_data(order.to_dict(), odoo, shop_url=shop_url)
        success = result[0] if isinstance(result, tuple) else result
        msg = result[1] if isinstance(result, tuple) else ("Synced" if success else "Failed")
        return jsonify({"message": f"Order {order_name}: {msg}"})

    except Exception as e:
        log_event('System', 'Error', f"Manual sync failed for {order_name}: {e}", shop_url=shop_url)
        return jsonify({"message": f"Error: {str(e)}"}), 500



@app.route('/sync/status')
def get_sync_status():
    # Legacy endpoint — now delegates to the unified dashboard status API
    from utils import q_default
    queued_count = q_default.count
    started_jobs = q_default.started_job_registry.count
    failed_count = q_default.failed_job_registry.count
    return jsonify({
        "status": "Online",
        "pending_batches": queued_count,
        "active_workers": started_jobs,
        "failed_tasks": failed_count,
        "queue_name": q_default.name
    })


@app.route('/api/dashboard/status')
@require_shopify_session
def api_dashboard_status():
    """
    Single endpoint for all live dashboard data:
    - Queue counts (both queues combined)
    - SyncHealth per entity
    - Redis TTL per entity (seconds until next scheduled run)
    - System checks: Redis, workers, Shopify token, Odoo config
    """
    shop_url = request.args.get('shop')

    result = {}

    # --- 1. Queue counts (critical + default combined) ---
    try:
        pending = q_critical.count + q_default.count
        active  = q_critical.started_job_registry.count + q_default.started_job_registry.count
        failed  = q_critical.failed_job_registry.count  + q_default.failed_job_registry.count
        result['queue'] = {'pending': pending, 'active': active, 'failed': failed}
        result['redis_ok'] = True
    except Exception as e:
        result['queue'] = {'pending': 0, 'active': 0, 'failed': 0}
        result['redis_ok'] = False
        result['redis_error'] = str(e)

    # --- 2. SyncHealth rows ---
    ENTITY_KEY_MAP = {
        'inventory':    f"last_inv_{shop_url}",
        'fulfillment':  f"last_ful_{shop_url}",
        'cancellation': f"last_cancel_{shop_url}",
        'payment':      f"last_pay_sync_{shop_url}",
        'return':       f"last_ret_sync_{shop_url}",
        'customer':     f"last_cust_sync_{shop_url}",
        'product':      f"last_prod_sync_{shop_url}",
    }
    try:
        now = datetime.utcnow()
        health_rows = {}
        rows = SyncHealth.query.filter_by(shop_url=shop_url).all()
        row_map = {r.entity: r for r in rows}

        for entity, interval in _entity_intervals(shop_url).items():
            row = row_map.get(entity)
            ttl_val = conn.ttl(ENTITY_KEY_MAP[entity])
            # ttl_val: -2 = key gone (will run next cycle), -1 = no expiry (stuck), >=0 = seconds remaining
            next_run_secs = ttl_val if ttl_val >= 0 else 0

            health_rows[entity] = {
                'interval_secs': interval,
                'last_attempt':  row.last_attempt_at.strftime('%Y-%m-%d %H:%M:%S') if row and row.last_attempt_at else None,
                'last_success':  row.last_success_at.strftime('%Y-%m-%d %H:%M:%S') if row and row.last_success_at else None,
                'failures':      row.consecutive_failures if row else 0,
                'last_error':    (row.last_error[:120] if row and row.last_error else None),
                'next_run_secs': next_run_secs,
                'ttl_missing':   (ttl_val == -2),  # key gone = runs on next scheduler tick
                'ttl_stuck':     (ttl_val == -1),
                # Staleness: seconds since last attempt vs 2x interval
                'stale_secs':    int((now - row.last_attempt_at).total_seconds()) if row and row.last_attempt_at else None,
                'stale_threshold': interval * 2,
            }
        # Orders are webhook-driven — no interval, no TTL key; track health by failure count only
        order_row = row_map.get('order')
        health_rows['order'] = {
            'interval_secs': None,
            'last_attempt':  order_row.last_attempt_at.strftime('%Y-%m-%d %H:%M:%S') if order_row and order_row.last_attempt_at else None,
            'last_success':  order_row.last_success_at.strftime('%Y-%m-%d %H:%M:%S') if order_row and order_row.last_success_at else None,
            'failures':      order_row.consecutive_failures if order_row else 0,
            'last_error':    (order_row.last_error[:120] if order_row and order_row.last_error else None),
            'next_run_secs': None,
            'ttl_missing':   False,
            'ttl_stuck':     False,
            'stale_secs':    None,
            'stale_threshold': None,
        }

        result['health'] = health_rows
    except Exception as e:
        result['health'] = {}
        result['health_error'] = str(e)

    # --- 3. System checks ---
    try:
        shop = Shop.query.filter_by(shop_url=shop_url).first()
        result['system'] = {
            'shopify_ok':   bool(shop and shop.access_token),
            'odoo_ok':      bool(shop and shop.odoo_url and shop.odoo_username),
            'odoo_url':     shop.odoo_url if shop else None,
        }
    except Exception as e:
        result['system'] = {'shopify_ok': False, 'odoo_ok': False}

    # --- 4. Failed orders needing retry ---
    try:
        result['failed_orders'] = FailedSyncOrder.query.filter_by(shop_url=shop_url).count()
    except:
        result['failed_orders'] = 0

    return jsonify(result)


def background_refund_sync(shop_url, refund_data):
    with app.app_context():
        success, message = process_refund_data(refund_data, shop_url)
        if success:
            log_event('Refund', 'Success', message, shop_url=shop_url)
        else:
            log_event('Refund', 'Error', message, shop_url=shop_url)
            

def order_sync_failed(job, connection, type, value, traceback):
    """
    RQ calls this after a job exhausts all retries.
    Saves the order to FailedSyncOrder so the hourly retry job can pick it up.
    """
    with app.app_context():
        try:
            shop_url   = job.args[0]
            order_data = job.args[1]
            shopify_id = str(order_data.get('id', ''))
            order_name = order_data.get('name', shopify_id)

            # Don't queue cancelled orders for retry
            if order_data.get('cancelled_at'):
                return

            existing = FailedSyncOrder.query.filter_by(shop_url=shop_url, shopify_id=shopify_id).first()
            if existing:
                existing.last_attempt_at = datetime.utcnow()
                existing.attempt_count  += 1
                existing.last_error      = str(value)
            else:
                db.session.add(FailedSyncOrder(
                    shop_url=shop_url,
                    shopify_id=shopify_id,
                    order_data=json.dumps(order_data),
                    last_error=str(value),
                ))
            db.session.commit()
            log_event('Order', 'Warning',
                f"Order {order_name} queued for hourly retry after all attempts failed.",
                shop_url=shop_url)
        except Exception as e:
            db.session.rollback()
            print(f"order_sync_failed callback error: {e}")


def background_order_sync(shop_url, order_data):
    """
    Runs inside the Worker Process.
    Raises on failure so RQ's Retry mechanism activates.
    """
    with app.app_context():
        odoo = get_odoo_connection(shop_url)
        if not odoo:
            log_event('Order', 'Error', "Auto Sync Failed: Could not connect to Odoo.", shop_url=shop_url)
            raise RuntimeError("Could not connect to Odoo")

        result = process_order_data(order_data, odoo, shop_url=shop_url)

        if isinstance(result, tuple):
            success, msg = result
        else:
            success, msg = result, "Processed"

        if success:
            if "Synced" in msg:
                log_event('Order', 'Success', f"Auto Sync: {msg}", shop_url=shop_url)
                set_config('last_order_sync_success',
                           datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S'),
                           shop_url=shop_url)
                _update_sync_health(shop_url, 'order', success=True)
        else:
            # Permanent skip — no point retrying
            if "Cancelled" in msg:
                return
            log_event('Order', 'Error', f"Auto Sync Failed: {msg}", shop_url=shop_url)
            _update_sync_health(shop_url, 'order', success=False, error=RuntimeError(msg))
            raise RuntimeError(msg)
    


@app.route('/test/simulate_order', methods=['POST'])
def test_sim_dummy():
     shop_url = request.args.get('shop')
     log_event('System', 'Success', "Test Connection Successful (Logs Working)", shop_url=shop_url)
     return jsonify({"message": "Connection OK - Check Live Logs tab."})

# --- API: Fetch Companies (Dynamic & Secured) ---
@app.route('/api/odoo/companies')
@require_shopify_session # <--- Security Gate
def api_get_companies():
    shop_url = request.args.get('shop')
    
    # Connect dynamically using your utility
    odoo = get_odoo_connection(shop_url)
    
    if not odoo:
        # We return a 401 so the frontend knows it's an Auth/Connection issue
        return jsonify({
            'error': 'Connection Failed. Please check your Odoo URL and Credentials.'
        }), 401

    try:
        # Use the client's built-in helper method
        companies = odoo.get_companies()
        return jsonify(companies)
    except Exception as e:
        # Log the actual error for you, return a clean message for the user
        print(f"Odoo Company Fetch Error for {shop_url}: {e}")
        return jsonify({'error': 'Odoo server is reachable, but failed to fetch company list.'}), 500

# --- API: Fetch Locations (Dynamic) ---
@app.route('/api/odoo/locations')
@require_shopify_session
def api_get_locations():
    shop_url = request.args.get('shop')
    company_id = request.args.get('company_id')
    
    if not shop_url: return jsonify({'error': 'Missing shop param'})

    # Connect dynamically
    odoo = get_odoo_connection(shop_url)
    if not odoo: return jsonify({'error': 'Could not connect to Odoo'})

    try:
        # FIX: Use the client's built-in helper method
        locs = odoo.get_locations(company_id=company_id)
        return jsonify(locs)
    except Exception as e:
        return jsonify({'error': str(e)})



@app.route('/settings/save', methods=['POST'])
@app.route('/api/settings/save', methods=['POST'])
@app.route('/save_settings', methods=['POST'])
@require_shopify_session
def save_settings():
    # 1. Get Data FIRST so we can check it for the shop URL
    data = request.get_json(silent=True)
    if not data:
        data = request.form.to_dict()
    
    if not data: 
        return jsonify({"message": "Error: No data provided"}), 400

    # 2. ROBUST SHOP RETRIEVAL
    # Try URL first, then fall back to the data body (where the HTML form puts it)
    shop_url = request.args.get('shop')
    if not shop_url:
        shop_url = data.get('shop_url') or data.get('shop')

    if not shop_url:
        return jsonify({"message": "Error: Missing shop parameter"}), 400

    try:
        # 3. Query Database
        shop = Shop.query.filter_by(shop_url=shop_url).first()
        if not shop: 
            return jsonify({"message": f"Shop {shop_url} not found"}), 404

        # 4. Save Core Fields
        if 'odoo_company_id' in data: shop.odoo_company_id = int(data['odoo_company_id'])
        if 'company_id' in data: shop.odoo_company_id = int(data['company_id'])
        if 'odoo_url' in data: shop.odoo_url = data['odoo_url']
        if 'odoo_db' in data: shop.odoo_db = data['odoo_db']
        if 'odoo_user' in data: shop.odoo_username = data['odoo_user']
        # Only update password if user typed one (HTML forms send empty string if untouched)
        if data.get('odoo_pass') and data['odoo_pass'].strip(): 
            shop.odoo_password = data['odoo_pass']
            
        if 'sync_start_date' in data: shop.sync_start_date = data['sync_start_date']

        # Encrypt SMTP password before saving to AppSettings
        if data.get('smtp_pass') and data['smtp_pass'].strip():
            from security_utils import encrypt_val
            data['smtp_pass'] = encrypt_val(data['smtp_pass'])
        else:
            data.pop('smtp_pass', None)  # Don't overwrite with blank

        # 5. Save App Settings
        ignore_fields = ['odoo_company_id', 'company_id', 'sync_start_date', 'shop', 'shop_url', 'hmac', 'timestamp', 'odoo_url', 'odoo_db', 'odoo_user', 'odoo_pass']
        
        # --- ROBUST BOOLEAN HANDLING ---
        # Explicitly list keys that are checkboxes (True/False)
        boolean_keys = [
            'prod_sync_title', 'prod_sync_price', 'prod_sync_cost', 
            'prod_sync_desc', 'prod_sync_tags', 'prod_sync_images', 
            'prod_sync_vendor', 'prod_sync_barcode', 
            'prod_auto_create', 'prod_auto_publish',  # <--- CRITICAL ONES
            'prod_sync_meta_original_price', 'prod_sync_meta_vendor_code',
            'prod_sync_meta_qty_per_pack', 'prod_sync_meta_pack_size',
            'sync_zero_stock'
        ]

        # Check if we are saving Product Settings (detect by checking if one exists)
        # This prevents overwriting settings if we are saving a different form (like Customers)
        if 'prod_sync_price' in data or 'prod_auto_create' in data:
             for b_key in boolean_keys:
                 if b_key not in data:
                     # If missing from form, user unchecked it -> Set to False
                     data[b_key] = False  
                 else:
                     # If present, convert "on"/"true"/"1" string to Python Boolean
                     raw = str(data[b_key]).lower()
                     data[b_key] = raw in ['true', 'on', '1', 'yes']

        # Rules as they were before this save, so removed rules can release products at once.
        old_exclusion_rules = []
        if 'prod_exclusion_rules' in data:
            from services.products import get_exclusion_rules
            old_exclusion_rules = get_exclusion_rules(shop_url)

        for key, value in data.items():
            if key in ignore_fields: continue

            # An empty location list is what a form sends when Odoo locations
            # failed to load. Never let that wipe a working setup.
            if key in ('inventory_locations', 'inventory_locations_exclude', 'clearance_locations') \
                    and not value and get_config(key, [], shop_url=shop_url):
                log_event('Settings', 'Warning', f'Ignored an empty {key}: the saved list was kept.', shop_url=shop_url)
                continue

            # Save as JSON string
            val_str = json.dumps(value) 
            
            setting = AppSetting.query.filter_by(shop_url=shop_url, key=key).first()
            if setting: setting.value = val_str
            else: db.session.add(AppSetting(shop_url=shop_url, key=key, value=val_str))

        db.session.commit()
        
        automate_webhook_registration(shop_url)
        log_event('Settings', 'Success', 'Configuration saved successfully', shop_url=shop_url)

        # New/changed exclusion rules take effect immediately, not at the next sync.
        if 'prod_exclusion_rules' in data:
            try:
                start_exclusion_apply(shop_url, old_exclusion_rules)
            except Exception as e:
                log_event('Settings', 'Warning', f'Could not start exclusion archive: {e}', shop_url=shop_url)
        
        # --- FIXED RESPONSE LOGIC ---
        # 1. If the REQUEST was JSON (Dashboard), return JSON
        if request.is_json:
             return jsonify({"success": True, "message": "Configuration Saved"})
        
        # 2. Otherwise, it was a standard HTML Form (Connect Page), so Redirect
        return f"✅ Settings Saved! <script>window.location.href='/?shop={shop_url}';</script>"

    except Exception as e:
        db.session.rollback()
        return jsonify({"success": False, "message": str(e)}), 500
        

@app.route('/test/odoo_health', methods=['GET'])
@require_shopify_session
def test_odoo_health():
    shop_url = request.args.get('shop')
    if not shop_url: return "Missing shop param"
    
    import time
    log = []
    
    def add_log(msg):
        print(msg)
        log.append(msg + "<br>")

    add_log(f"--- DIAGNOSTIC START FOR {shop_url} ---")
    
    try:
        # 1. Test Connection & Auth
        start = time.time()
        odoo = get_odoo_connection(shop_url)
        if not odoo:
            return "FAILED: Could not authenticate (Check credentials)."
        auth_time = round(time.time() - start, 2)
        add_log(f"✅ Authentication successful ({auth_time}s)")
        
        # 2. Test Version
        version = odoo.common.version()
        add_log(f"✅ Odoo Ping: Alive (Version: {version.get('server_version')})")

        # 3. Test Search
        ids = odoo.models.execute_kw(
            odoo.db, odoo.uid, odoo.password,
            'product.product', 'search', [[['active', '=', True]]], {'limit': 1}
        )
        if ids:
            add_log(f"✅ DB Read successful (Found ID: {ids[0]})")

        # --- NEW: AUTO-REFRESH LOCATIONS DURING DIAGNOSTIC ---
        add_log("<b>Refreshing Warehouse Locations...</b>")
        odoo_locations = odoo.models.execute_kw(
            odoo.db, odoo.uid, odoo.password,
            'stock.location', 'search_read',
            [[['usage', '=', 'internal']]],
            {'fields': ['complete_name', 'usage']}
        )
        
        new_loc_list = [{"id": loc['id'], "name": loc['complete_name'], "type": loc['usage']} for loc in odoo_locations]
        
        # Update Database Config (Fixed for AppSetting)
        # We just use the helper function you already wrote!
        import json
        
        # set_config handles looking up the row, creating it if missing, 
        # and converting the list to JSON automatically.
        set_config('available_locations', new_loc_list, shop_url=shop_url)
        
        # If you prefer manual SQLalchemy for some reason:
        # setting = AppSetting.query.filter_by(shop_url=shop_url, key='available_locations').first()
        # val_str = json.dumps(new_loc_list)
        # if setting:
        #     setting.value = val_str
        # else:
        #     db.session.add(AppSetting(shop_url=shop_url, key='available_locations', value=val_str))
        
        db.session.commit()
        add_log(f"✅ Successfully refreshed {len(new_loc_list)} locations in database.")
        # ----------------------------------------------------

        add_log("--- DIAGNOSTIC PASSED ---")
        add_log("<i>You can now go back to settings to see WPW01/PICK</i>")
        return "".join(log)

    except Exception as e:
        add_log(f"❌ CRITICAL FAILURE: {str(e)}")
        return "".join(log)



def clean_failed_jobs():
    """
    Runs every 30 min. Belt-and-suspenders for critical sync jobs that exhaust
    all retries. Logs each failed job to SyncLog then removes it from the
    failed registry so the queue always stays clean.
    """
    try:
        from rq.job import Job
        for registry, label in [
            (q_critical.failed_job_registry, 'critical'),
            (q_default.failed_job_registry, 'default'),
        ]:
            for job_id in registry.get_job_ids():
                try:
                    job = Job.fetch(job_id, connection=conn)
                    shop_url = job.args[0] if job.args else 'System'
                    func_name = job.func_name.split('.')[-1] if job.func_name else 'unknown'
                    error_msg = str(job.exc_info)[:200] if job.exc_info else 'No details'
                    with app.app_context():
                        log_event(func_name, 'Error',
                                  f"[{label}] Job exhausted all retries: {error_msg}",
                                  shop_url=shop_url)
                    registry.remove(job, delete_job=True)
                    print(f"[CleanFailedJobs] Removed and logged failed job {job_id} ({func_name})")
                except Exception as e:
                    print(f"[CleanFailedJobs] Could not process job {job_id}: {e}")
    except Exception as e:
        print(f"[CleanFailedJobs] Outer error: {e}")


# 1. Define Cleanup Function FIRST
def cleanup_old_logs():
    """Deletes logs older than 14 days to keep DB light."""
    with app.app_context():
        cutoff = datetime.utcnow() - timedelta(days=14)
        try:
            deleted = SyncLog.query.filter(SyncLog.timestamp < cutoff).delete()
            db.session.commit()
        except Exception as e:
            db.session.rollback()
            print(f"Maintenance Error: {e}")

# --- SCHEDULER LOGIC (Runs in Clock Process) ---

@_job_safe
def poll_missed_orders(shop_url):
    """
    Every 30 mins: fetches last 48 hours of Shopify orders and enqueues any
    not yet in ProcessedOrder. Catches orders missed due to webhook failures.
    """
    with app.app_context():
        if not setup_shopify_session(shop_url):
            log_event('Order', 'Error', "Order poll: Shopify auth failed.", shop_url=shop_url)
            return

        odoo = get_odoo_connection(shop_url)
        if not odoo:
            return

        try:
            from datetime import timedelta
            since = (datetime.utcnow() - timedelta(hours=48)).strftime('%Y-%m-%dT%H:%M:%SZ')
            orders = shopify.Order.find(status='any', created_at_min=since, limit=250)

            new_count = 0
            for order in orders:
                shopify_id = str(order.id)
                already_done = ProcessedOrder.query.filter_by(shopify_id=shopify_id, shop_url=shop_url).first()
                already_failed = FailedSyncOrder.query.filter_by(shopify_id=shopify_id, shop_url=shop_url).first()
                if not already_done and not already_failed:
                    q_critical.enqueue(
                        background_order_sync,
                        shop_url,
                        order.to_dict(),
                        retry=Retry(max=5, interval=[60, 120, 240, 600, 1200]),
                        on_failure=order_sync_failed,
                    )
                    new_count += 1

            if new_count > 0:
                log_event('Order', 'Info',
                    f"Order poll: found and enqueued {new_count} unsynced order(s).",
                    shop_url=shop_url)
        except Exception as e:
            log_event('Order', 'Error', f"Order poll error: {e}", shop_url=shop_url)


@_job_safe
def check_and_repair_webhooks(shop_url):
    """
    Hourly: verifies all required webhooks exist in Shopify.
    Recreates any missing ones automatically — no human needed.
    """
    with app.app_context():
        if not setup_shopify_session(shop_url):
            return

        required_topics = [
            'orders/create', 'orders/updated', 'orders/paid', 'orders/cancelled',
            'products/create', 'refunds/create', 'inventory_levels/update',
        ]
        app_host = os.getenv('HOST')
        if not app_host:
            return
        target_address = f"{app_host}/webhooks/shopify"

        try:
            existing = shopify.Webhook.find()
            existing_topics = {h.topic for h in existing}
            missing = [t for t in required_topics if t not in existing_topics]

            if missing:
                log_event('System', 'Warning',
                    f"Auto-repair: {len(missing)} missing webhook(s) detected, recreating now.",
                    shop_url=shop_url)
                for topic in missing:
                    hook = shopify.Webhook()
                    hook.topic = topic
                    hook.address = target_address
                    hook.format = 'json'
                    try:
                        hook.save()
                        log_event('System', 'Info', f"Auto-repair: recreated {topic}.", shop_url=shop_url)
                    except Exception as e:
                        log_event('System', 'Error', f"Auto-repair webhook {topic} failed: {e}", shop_url=shop_url)
        except Exception as e:
            log_event('System', 'Error', f"Webhook health check error: {e}", shop_url=shop_url)


@_job_safe
def retry_failed_orders(shop_url):
    """
    Hourly job: re-enqueues orders from FailedSyncOrder until they succeed.
    Orders exceeding MAX_FAILED_ORDER_ATTEMPTS are flagged and an alert email is sent.
    """
    with app.app_context():
        pending = FailedSyncOrder.query.filter_by(shop_url=shop_url).all()
        if not pending:
            return

        log_event('Order', 'Info', f"Hourly retry: processing {len(pending)} failed order(s).", shop_url=shop_url)

        if not setup_shopify_session(shop_url):
            log_event('Order', 'Error', "Hourly retry: could not activate Shopify session.", shop_url=shop_url)
            return

        capped = []
        skipped_cancelled = 0
        for failed in pending:
            # Cap: if exceeded max attempts, stop retrying and alert
            if failed.attempt_count >= MAX_FAILED_ORDER_ATTEMPTS:
                capped.append(failed)
                continue

            try:
                order_data = json.loads(failed.order_data)

                # Check current Shopify status — skip if cancelled
                try:
                    live_order = shopify.Order.find(failed.shopify_id)
                    if live_order and getattr(live_order, 'cancelled_at', None):
                        db.session.delete(failed)
                        db.session.commit()
                        skipped_cancelled += 1
                        continue
                except Exception:
                    pass

                lock = ProcessedOrder.query.filter_by(shopify_id=failed.shopify_id, shop_url=shop_url).first()
                if lock:
                    db.session.delete(lock)
                    db.session.commit()
                db.session.delete(failed)
                db.session.commit()
                q_critical.enqueue(
                    background_order_sync,
                    shop_url,
                    order_data,
                    retry=Retry(max=5, interval=[60, 120, 240, 600, 1200]),
                    on_failure=order_sync_failed,
                )
            except Exception as e:
                db.session.rollback()
                log_event('Order', 'Error',
                    f"Hourly retry could not re-enqueue order {failed.shopify_id}: {e}",
                    shop_url=shop_url)

        if skipped_cancelled:
            log_event('Order', 'Info',
                f"Hourly retry: dropped {skipped_cancelled} cancelled order(s) from retry queue.",
                shop_url=shop_url)

        if capped:
            order_names = ', '.join(f.shopify_id for f in capped)
            log_event('Order', 'Error',
                f"ALERT: {len(capped)} order(s) exceeded {MAX_FAILED_ORDER_ATTEMPTS} retry attempts and need manual investigation: {order_names}",
                shop_url=shop_url)
            # Send alert email if configured
            try:
                alert_email = get_config('alert_email', shop_url=shop_url)
                if alert_email:
                    from utils import send_inventory_alert
                    # Reuse email infrastructure with a custom message
                    import smtplib
                    from email.message import EmailMessage
                    msg = EmailMessage()
                    msg['Subject'] = f"[{shop_url}] ⚠️ Orders Need Manual Sync"
                    msg['From'] = "hello@tripsterdevelopers.com"
                    msg['To'] = alert_email
                    msg.set_content(
                        f"The following Shopify orders have exceeded {MAX_FAILED_ORDER_ATTEMPTS} "
                        f"automatic retry attempts and could not be synced to Odoo:\n\n"
                        + '\n'.join(f"• Order ID {f.shopify_id} — last error: {f.last_error}" for f in capped)
                        + "\n\nPlease check the order data in Shopify and Odoo and sync manually from the dashboard."
                    )
                    smtp_password = os.getenv('SMTP_PASSWORD')
                    if smtp_password:
                        with smtplib.SMTP_SSL("premium74.web-hosting.com", 465) as smtp:
                            smtp.login("hello@tripsterdevelopers.com", smtp_password)
                            smtp.send_message(msg)
            except Exception as email_err:
                print(f"Failed to send capped-order alert: {email_err}")


def _run_shop_schedule(shop_url):
    """
    Runs all scheduled tasks for a single shop.
    Isolated so one shop crashing doesn't affect other shops.
    """
    # LOG FLUSHER (Every 10 mins)
    if not conn.get(f"last_log_flush_{shop_url}"):
        try:
            count_key = f"log_buffer_products_{shop_url}"
            pending_count = conn.get(count_key)
            if pending_count and int(pending_count) > 0:
                log_event('Product', 'Success',
                    f"Webhook Batch: Updated {int(pending_count)} products in the last 10 minutes.",
                    shop_url=shop_url)
                conn.delete(count_key)
            conn.setex(f"last_log_flush_{shop_url}", 600, "done")
        except Exception as e:
            print(f"Log Flush Error for {shop_url}: {e}")

    retry_fast = Retry(max=3, interval=[300, 900, 1800])   # 5m, 15m, 30m
    retry_slow = Retry(max=3, interval=[600, 1800, 3600])  # 10m, 30m, 1h

    # 1. Inventory Sync — interval configurable per shop (default 30 mins).
    # Lowered for a campaign so the storefront trails Odoo by minutes, not half
    # an hour; the clearance pass keeps its own slower cadence.
    try:
        inv_secs = int(get_config('inventory_interval_secs', 1800, shop_url=shop_url) or 1800)
    except (TypeError, ValueError):
        inv_secs = 1800
    inv_secs = max(60, min(inv_secs, 86400))
    if not conn.get(f"last_inv_{shop_url}"):
        q_critical.enqueue(run_inventory_sync, shop_url, job_timeout=3600, retry=retry_fast)
        conn.setex(f"last_inv_{shop_url}", inv_secs, "done")
        print(f"⏰ Triggered Inventory Sync for {shop_url} (every {inv_secs}s)")

    # 1b. Storefront Self-Heal (Every hour)
    # Runs after inventory so it judges the storefront on fresh stock numbers.
    if not conn.get(f"last_self_heal_{shop_url}"):
        q_default.enqueue(run_self_heal, shop_url, job_timeout=1800, retry=retry_slow)
        conn.setex(f"last_self_heal_{shop_url}", 3600, "done")
        print(f"⏰ Triggered Self-Heal for {shop_url}")

    # 2. Fulfillment Sync (Every hour)
    if not conn.get(f"last_ful_{shop_url}"):
        q_critical.enqueue(run_fulfillment_sync, shop_url, job_timeout=600, retry=retry_fast)
        conn.setex(f"last_ful_{shop_url}", 3600, "done")

    # 3. Cancellation Sync (Every 5 mins)
    if not conn.get(f"last_cancel_{shop_url}"):
        q_critical.enqueue(run_cancellation_sync, shop_url, job_timeout=600, retry=retry_fast)
        conn.setex(f"last_cancel_{shop_url}", 300, "done")

    # 3b. Payment Sync (Every 10 mins) - marks Shopify orders paid once Odoo
    # has them fully invoiced and paid. Does nothing unless the shop has
    # payment_sync_enabled set. See services/payments.py.
    if not conn.get(f"last_pay_sync_{shop_url}"):
        q_critical.enqueue(run_payment_sync, shop_url, job_timeout=600, retry=retry_fast)
        conn.setex(f"last_pay_sync_{shop_url}", 600, "done")

    # 4. Return Sync (Every hour)
    if not conn.get(f"last_ret_sync_{shop_url}"):
        q_critical.enqueue(run_return_sync, shop_url, job_timeout=600, retry=retry_fast)
        conn.setex(f"last_ret_sync_{shop_url}", 3600, "done")

    # 5. Customer Sync (Every 12 hours)
    if not conn.get(f"last_cust_sync_{shop_url}"):
        q_default.enqueue(run_customer_sync, shop_url, job_timeout=3600, retry=retry_slow)
        conn.setex(f"last_cust_sync_{shop_url}", 43200, "done")

    # 6. Product Sync (Every 24 hours)
    if not conn.get(f"last_prod_sync_{shop_url}"):
        q_default.enqueue(run_product_sync, shop_url, job_timeout=3600, retry=retry_slow)
        conn.setex(f"last_prod_sync_{shop_url}", 86400, "done")

    # 7. Monthly Full Catalog Sync (1st of month, midnight NZT)
    try:
        nz_tz = pytz.timezone('Pacific/Auckland')
        nz_time = datetime.now(nz_tz)
        if nz_time.day == 1 and nz_time.hour == 0:
            month_key = f"full_sync_{nz_time.year}_{nz_time.month}_{shop_url}"
            if not conn.get(month_key):
                from services.products import sync_all_products_absolute_master
                q_default.enqueue(sync_all_products_absolute_master, shop_url, job_timeout=3600)
                conn.setex(month_key, 86400 * 31, "done")
                log_event('System', 'Info',
                    "Automated Monthly Full Catalog Sync Triggered at Midnight NZT.",
                    shop_url=shop_url)
    except Exception as e:
        print(f"Monthly Sync Error for {shop_url}: {e}")

    # 8. Hourly retry of permanently failed orders
    if not conn.get(f"last_failed_order_retry_{shop_url}"):
        q_critical.enqueue(retry_failed_orders, shop_url, job_timeout=1800)
        conn.setex(f"last_failed_order_retry_{shop_url}", 3600, "done")

    # 9. Poll Shopify for missed orders every 30 mins (webhook gap fallback)
    if not conn.get(f"last_order_poll_{shop_url}"):
        q_critical.enqueue(poll_missed_orders, shop_url, job_timeout=600)
        conn.setex(f"last_order_poll_{shop_url}", 1800, "done")

    # 10. Auto-repair missing webhooks every hour
    if not conn.get(f"last_webhook_check_{shop_url}"):
        q_default.enqueue(check_and_repair_webhooks, shop_url, job_timeout=300)
        conn.setex(f"last_webhook_check_{shop_url}", 3600, "done")

    # 11. Sync health monitor (every 2 hours) — re-triggers any stale entity
    if not conn.get(f"last_health_monitor_{shop_url}"):
        q_default.enqueue(sync_health_monitor, shop_url, job_timeout=120)
        conn.setex(f"last_health_monitor_{shop_url}", 7200, "done")


def run_schedule():
    """
    Robust Scheduler: Uses Redis keys to track job timing.
    Each shop runs in isolation — one crash cannot affect others.
    """
    print("🕒 Scheduler Started")

    while True:
        try:
            with app.app_context():
                # 1. Per-shop tasks
                active_shops = Shop.query.filter_by(is_active=True).all()
                for shop in active_shops:
                    try:
                        _run_shop_schedule(shop.shop_url)
                    except Exception as e:
                        print(f"Scheduler Error for {shop.shop_url}: {e}")

                # 2. Global maintenance — log cleanup (once per day)
                if not conn.get("last_log_cleanup"):
                    cleanup_old_logs()
                    conn.setex("last_log_cleanup", 86400, "done")

                # 2b. Global — keep expiring-token refresh tokens alive for
                # stores with no Shopify traffic (once per day). No-op for
                # legacy shops.
                if not conn.get("last_token_keepalive"):
                    conn.setex("last_token_keepalive", 86400, "done")
                    try:
                        print(f"Token keep-alive: {shopify_tokens.refresh_aging_tokens()}")
                    except Exception as e:
                        print(f"Token keep-alive error: {type(e).__name__}")

                # 3. Global — clean RQ failed registries every 30 min
                if not conn.get("last_failed_job_cleanup"):
                    q_default.enqueue(clean_failed_jobs, job_timeout=60)
                    conn.setex("last_failed_job_cleanup", 1800, "done")

                # 4. Global — AI daily health report (once per day)
                # Disabled: Anthropic account is out of API credits, so this was
                # failing every day and logging an error. Re-enable by uncommenting
                # once credits are topped up — the manual "Send AI Report Now"
                # button still works either way.
                # if not conn.get("last_ai_daily_report"):
                #     q_default.enqueue(run_ai_report_job, job_timeout=120)
                #     conn.setex("last_ai_daily_report", 86400, "done")

        except Exception as e:
            # Catch DB connection errors etc. so the clock process never dies
            print(f"Scheduler outer loop error: {e}")

        time.sleep(10)

def sync_images_only_manual(shop_url):
    """
    OPTIMIZED Image Sync: Groups variants by Template.
    FIX: Now correctly fetches Company ID from the Shop table.
    """
    with app.app_context():
        odoo = get_odoo_connection(shop_url)
        if not odoo or not setup_shopify_session(shop_url): return
        
        # FIX 1: Fetch Company ID directly from Shop Table (skipping get_config helper)
        shop_record = Shop.query.filter_by(shop_url=shop_url).first()
        company_id = shop_record.odoo_company_id if shop_record else None
        
        log_event('Image Sync', 'Info', f"Starting Optimized Image Sync for Company ID: {company_id}...", shop_url=shop_url)
        
        # FIX 2: Strict Domain
        domain = [['type', 'in', ['product', 'consu']], ['active', '=', True], ['sale_ok', '=', True]]
        if company_id: domain.append(['company_id', '=', int(company_id)])
        
        # LOG THE DOMAIN (So we can debug if it happens again)
        print(f"DEBUG: Image Sync Domain: {domain}")

        try:
            # Get all IDs
            all_ids = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                'product.product', 'search', [domain])
        except Exception as e:
            log_event('Image Sync', 'Error', f"Odoo Search Failed: {e}", shop_url=shop_url)
            return

        total_variants = len(all_ids)
        log_event('Image Sync', 'Info', f"Scanned {total_variants} sellable products. Grouping by Template...", shop_url=shop_url)

        # 2. Process in Batches to Group by Template
        BATCH_SIZE = 500  # Larger batch for metadata
        unique_templates = {} # Map: tmpl_id -> {sku, id}
        
        for i in range(0, total_variants, BATCH_SIZE):
            batch_ids = all_ids[i:i + BATCH_SIZE]
            try:
                # Fetch minimal data to group them
                data = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                    'product.product', 'read', [batch_ids], {'fields': ['default_code', 'product_tmpl_id']})
                
                for p in data:
                    sku = p.get('default_code')
                    if not sku: continue
                    
                    # Group by Template ID
                    tmpl_id = p['product_tmpl_id'][0] if p.get('product_tmpl_id') else p['id']
                    if tmpl_id not in unique_templates:
                        unique_templates[tmpl_id] = p['id'] # Store the Product ID to fetch image later
            except: continue

        real_count = len(unique_templates)
        log_event('Image Sync', 'Info', f"Consolidated to {real_count} Unique Products. Downloading images...", shop_url=shop_url)

        # 3. Download & Sync Images for Unique Templates ONLY
        processed = 0
        updates = 0
        final_ids = list(unique_templates.values())
        
        # Process images in small batches (20) to prevent "IncompleteRead"
        IMG_BATCH = 20
        for i in range(0, len(final_ids), IMG_BATCH):
            chunk = final_ids[i:i + IMG_BATCH]
            try:
                prod_data = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                    'product.product', 'read', [chunk], {'fields': ['default_code', 'image_1920']})
            except: continue

            for p in prod_data:
                sku = p.get('default_code')
                img_b64 = p.get('image_1920')
                if not sku or not img_b64: continue

                # Decode & Clean
                if isinstance(img_b64, bytes): img_str = img_b64.decode('utf-8')
                else: img_str = img_b64
                img_str = img_str.replace("\n", "")

                # Check Hash
                current_hash = hashlib.md5(img_str.encode('utf-8')).hexdigest()
                pm = ProductMap.query.filter_by(sku=sku).first()
                if pm and pm.image_hash == current_hash: continue

                # Sync to Shopify
                sid = find_shopify_product_by_sku(sku, shop_url=shop_url)
                if sid:
                    try:
                        sp = shopify.Product.find(sid)
                        image = shopify.Image(prefix_options={'product_id': sp.id})
                        image.attachment = img_str
                        sp.images = [image]
                        sp.save()

                        if not pm:
                            pm = ProductMap(sku=sku, odoo_product_id=p['id'], shopify_variant_id='0')
                            db.session.add(pm)
                        pm.image_hash = current_hash
                        db.session.commit()
                        updates += 1
                    except: db.session.rollback()
            
            processed += len(chunk)
            if processed % 50 == 0:
                log_event('Image Sync', 'Info', f"Synced images for {processed}/{real_count} products...", shop_url=shop_url)

        log_event('Image Sync', 'Success', f"Done. Updated {updates} images.", shop_url=shop_url)

def emergency_purge_junk_products(shop_url):
    """
    CLEANUP TOOL: Archives (soft-deletes) active Shopify products not found in Odoo.
    Products are archived, not permanently deleted — fully reversible from Shopify Admin.
    """
    with app.app_context():
        # 1. Connect
        odoo = get_odoo_connection(shop_url)
        if not odoo or not setup_shopify_session(shop_url): 
            log_event('Cleanup', 'Error', "Connection failed. Aborting.", shop_url=shop_url)
            return

        # 2. FIX: Fetch Company ID correctly from Shop Table
        shop_record = Shop.query.filter_by(shop_url=shop_url).first()
        company_id = shop_record.odoo_company_id if shop_record else None

        if not company_id:
            log_event('Cleanup', 'Error', "No Company ID set. Please save settings first.", shop_url=shop_url)
            return

        log_event('Cleanup', 'Info', f"Fetching valid SKUs for Company {company_id}...", shop_url=shop_url)
        
        # 3. Get Valid Odoo SKUs
        domain = [
            ['type', 'in', ['product', 'consu']],
            ['company_id', '=', int(company_id)],
            ['active', '=', True] # Only keep Active products
        ]
        
        try:
            valid_products = odoo.models.execute_kw(
                odoo.db, odoo.uid, odoo.password,
                'product.product', 'search_read', [domain], 
                {'fields': ['default_code']}
            )
        except Exception as e:
            log_event('Cleanup', 'Error', f"Odoo Error: {e}", shop_url=shop_url)
            return

        valid_skus = set()
        for p in valid_products:
            if p.get('default_code'):
                valid_skus.add(p['default_code'])
                # Also whitelist the UNIT version if you use packs
                valid_skus.add(f"{p['default_code']}-UNIT")

        if len(valid_skus) < 5:
            log_event('Cleanup', 'Error', "Safety Stop: Too few products found in Odoo. Aborting to prevent accidental wipe.", shop_url=shop_url)
            return

        log_event('Cleanup', 'Info', f"Found {len(valid_skus)} valid SKUs. Scanning Active Shopify Products...", shop_url=shop_url)

        # 4. Scan & Archive (soft-delete — reversible from Shopify Admin)
        # We only look at ACTIVE products. Already-archived products are ignored.
        page = shopify.Product.find(limit=250, status='active')
        archived_count = 0
        skip_count = 0

        while page:
            for sp in page:
                # Check ALL variants — a product is valid if ANY variant's SKU is in valid_skus
                # This protects pack products where variants[0] might use a suffixed SKU
                product_skus = [str(v.sku).strip() for v in sp.variants if v.sku]
                is_valid = any(s in valid_skus for s in product_skus)

                if not product_skus or not is_valid:
                    try:
                        sp.status = 'archived'
                        sp.save()
                        archived_count += 1
                        if archived_count % 10 == 0:
                            print(f"Archived junk: {sp.title} ({product_skus})")
                    except Exception as e:
                        print(f"Failed to archive {sp.id}: {e}")
                else:
                    skip_count += 1

            if page.has_next_page():
                page = page.next_page()
            else:
                break

        log_event('Cleanup', 'Success',
            f"Purge Complete. Archived {archived_count} junk products ({skip_count} valid products kept). "
            f"Archived products are reversible — restore from Shopify Admin → Products → Archived.",
            shop_url=shop_url)
        

def check_for_corrupted_categories(shop_url):
    with app.app_context():
        odoo = get_odoo_connection(shop_url)
        if not odoo: 
            log_event('Diagnostic', 'Error', "No Odoo connection.")
            return

        log_event('Diagnostic', 'Info', "--- STARTING SCAN ---")
        try:
            cats = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password, 
                'pos.category', 'search_read', [[]], {'fields': ['id', 'name', 'parent_id']}
            )
        except Exception as e:
            log_event('Diagnostic', 'Error', f"Scan failed: {e}")
            return

        found_issues = 0
        for c in cats:
            c_id = c.get('id')
            c_name = c.get('name')
            
            if not c_name or str(c_name) == 'False':
                log_event('Diagnostic', 'Error', f"CORRUPTED: ID {c_id} has NO NAME.")
                found_issues += 1
            
            parent = c.get('parent_id')
            if parent and (not parent[1] or str(parent[1]) == 'False'):
                log_event('Diagnostic', 'Error', f"CORRUPTED PARENT: Category '{c_name}' (ID {c_id})")
                found_issues += 1

        if found_issues == 0:
            log_event('Diagnostic', 'Success', "✅ No corruption found in POS Categories.")
        else:
            log_event('Diagnostic', 'Warning', f"❌ Found {found_issues} corrupted records.")


# --- GDPR WEBHOOKS ---
# Shopify mandatory compliance webhooks. Each handler verifies the HMAC, hands
# the work to the RQ default queue (thread fallback if Redis is unreachable)
# and returns 200 at once. The work itself lives in services/gdpr.py and only
# touches this app's own database, never the merchant's Odoo.
# Logging rule: shop domain, topic, numeric ids and counts only. No emails,
# names or payloads.
GDPR_JOB_FAILURE_TTL = 7 * 24 * 3600   # failed jobs keep the payload in Redis; cap it


def gdpr_job(kind, shop_url, payload):
    """RQ entry point (defined in app.py so the worker always resolves it)."""
    with app.app_context():
        try:
            if kind == 'data_request':
                smtp = {'server': SMTP_SERVER, 'port': SMTP_PORT,
                        'sender': SMTP_FROM, 'password': os.getenv('SMTP_PASSWORD')}
                recipient = (get_config('alert_email', '', shop_url=shop_url) or '').strip()
                result = gdpr_service.handle_data_request(shop_url, payload,
                                                          recipient=recipient or None, smtp=smtp)
            elif kind == 'customer_redact':
                result = gdpr_service.redact_customer(shop_url, payload)
            elif kind == 'shop_redact':
                result = gdpr_service.redact_shop(shop_url)
            else:
                return
            print(f"GDPR {kind} done for {shop_url}: {result}")
        except Exception as e:
            db.session.rollback()
            print(f"GDPR {kind} failed for {shop_url}: {type(e).__name__}")
            raise


def _dispatch_gdpr(kind, shop_url, payload):
    try:
        q_default.enqueue(gdpr_job, kind, shop_url, payload,
                          retry=Retry(max=3, interval=[60, 300, 900]),
                          result_ttl=0, failure_ttl=GDPR_JOB_FAILURE_TTL)
    except Exception as e:
        print(f"GDPR {kind} enqueue failed for {shop_url} ({type(e).__name__}); running in a thread")
        def _run():
            try:
                gdpr_job(kind, shop_url, payload)
            except Exception:
                pass
        threading.Thread(target=_run, daemon=True).start()


def _gdpr_webhook(kind):
    raw_body = request.get_data()
    if not verify_shopify(raw_body, request.headers.get('X-Shopify-Hmac-Sha256')):
        return "Unauthorized", 401
    shop_url = request.headers.get('X-Shopify-Shop-Domain')
    try:
        payload = json.loads(raw_body or b'{}')
    except Exception:
        payload = {}
    shop_url = shop_url or payload.get('shop_domain')
    if not shop_url:
        return "Acknowledged", 200
    _dispatch_gdpr(kind, shop_url, payload)
    return "Acknowledged", 200


@app.route('/gdpr/customers/data_request', methods=['POST'])
def gdpr_customer_data_request():
    return _gdpr_webhook('data_request')


@app.route('/gdpr/customers/redact', methods=['POST'])
def gdpr_customer_redact():
    return _gdpr_webhook('customer_redact')


@app.route('/gdpr/shop/redact', methods=['POST'])
def gdpr_shop_redact():
    return _gdpr_webhook('shop_redact')

@app.route('/api/diagnostics/unmapped_products', methods=['GET'])
def api_get_unmapped_products():
    shop_url = request.args.get('shop')
    
    # --- FIX START ---
    # We use setup_shopify_session (which exists), NOT verify_shopify_session (which does not).
    if not setup_shopify_session(shop_url): 
        return jsonify({'error': 'Unauthorized: Could not connect to Shopify'}), 401
    # --- FIX END ---

    try:
        with app.app_context():
            # 1. Get list of ALREADY mapped Odoo IDs to ignore
            mapped_records = ProductMap.query.filter(ProductMap.shop_url == shop_url, ProductMap.odoo_product_id > 0).all()
            mapped_skus = {m.sku for m in mapped_records}

            # 2. Fetch all Shopify products
            unmapped_items = []
            page = shopify.Product.find(limit=250, fields="id,title,variants,images")
            
            while page:
                for p in page:
                    image_url = p.images[0].src if p.images else ""
                    for v in p.variants:
                        # If variant has a SKU, but that SKU is NOT in our database...
                        if v.sku and v.sku not in mapped_skus:
                            unmapped_items.append({
                                'shopify_id': p.id,
                                'title': p.title,
                                'variant_title': v.title,
                                'sku': v.sku,
                                'image': image_url
                            })
                
                if page.has_next_page():
                    page = page.next_page()
                else:
                    break

            return jsonify({
                'count': len(unmapped_items), 
                'items': unmapped_items
            })

    except Exception as e:
        print(f"CRITICAL DIAGNOSTIC ERROR: {str(e)}")
        return jsonify({'error': str(e)}), 500
        

_DIAGNOSE_STDOUT_LOCK = threading.Lock()


@app.route('/api/diagnose/run', methods=['POST'])
@require_shopify_session
def api_run_deep_diagnose():
    shop_url = request.args.get('shop')
    data = request.json
    sku = data.get('sku')
    email = data.get('email')

    if not sku and not email:
        return jsonify({"success": False, "report": "Please provide a SKU or Email."})

    # redirect_stdout swaps a PROCESS-global, so two concurrent callers used to
    # capture each other's output and return interleaved, wrong-SKU reports.
    # Serialise the capture — the scan is short and this endpoint is manual.
    f = io.StringIO()
    try:
        with _DIAGNOSE_STDOUT_LOCK:
            with redirect_stdout(f):
                print(f"🚀 Launching Deep Scan for {shop_url}...\n")
                run_diagnosis(shop_url, target_sku=sku, target_email=email)
        return jsonify({"success": True, "report": f.getvalue()})
    except Exception as e:
        return jsonify({"success": False, "report": f"CRITICAL SYSTEM ERROR: {str(e)}"})


@app.route('/maintenance/shopify_locations', methods=['GET'])
@require_shopify_session
def api_shopify_locations():
    """
    READ-ONLY. Lists the shop's Shopify locations and, for any SKUs passed as
    ?skus=A,B,C, the inventory held at each one.

    The sync writes to a SINGLE Shopify location, but a variant's
    inventory_quantity is the TOTAL across every location. If the shop has more
    than one location holding stock, the storefront shows a number the
    connector never wrote and cannot correct, which reads as the site
    overstating stock while the sync reports nothing to update.
    """
    shop_url = request.args.get('shop')
    skus = [x for x in (request.args.get('skus') or '').split(',') if x.strip()]
    out = {'locations': [], 'configured_target': get_config('shopify_target_location_id', None, shop_url=shop_url)}
    try:
        for l in shopify.Location.find():
            out['locations'].append({'id': l.id, 'name': l.name, 'active': l.active})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

    if skus:
        client = shopify.GraphQL()
        details = []
        for sku in skus[:25]:
            q = """
            { productVariants(first: 3, query: "sku:'%s'") { edges { node {
                sku inventoryQuantity
                inventoryItem { id inventoryLevels(first: 10) { edges { node {
                    location { id name }
                    quantities(names: ["available","on_hand","committed"]) { name quantity }
                } } } } } } } }
            """ % sku.replace("'", "\\'")
            try:
                data = json.loads(client.execute(q))
                for e in data.get('data', {}).get('productVariants', {}).get('edges', []):
                    n = e['node']
                    if (n.get('sku') or '').strip() != sku:
                        continue
                    levels = []
                    for le in (n.get('inventoryItem') or {}).get('inventoryLevels', {}).get('edges', []):
                        ln = le['node']
                        levels.append({
                            'location': ln['location']['name'],
                            'quantities': {x['name']: x['quantity'] for x in (ln.get('quantities') or [])},
                        })
                    details.append({'sku': sku, 'total_inventory_quantity': n.get('inventoryQuantity'),
                                    'per_location': levels})
            except Exception as ex:
                details.append({'sku': sku, 'error': str(ex)})
        out['skus'] = details
    return jsonify(out)


@app.route('/maintenance/stock_reconcile', methods=['GET'])
@require_shopify_session
def api_stock_reconcile():
    """
    READ-ONLY full-catalogue stock check. Compares every active Shopify variant
    against the quantity the sync would push, and returns both numbers for each
    SKU that disagrees. Writes nothing.

    The inventory sync only logs what it changed, so a variant that has drifted
    and is not currently being corrected appears in no log at all. This is the
    only view that covers products which look fine.
    """
    shop_url = request.args.get('shop')
    from services.self_heal import reconcile_stock
    res = reconcile_stock(shop_url)
    limit = int(request.args.get('limit') or 200)
    return jsonify({
        'checked': res['checked'],
        'drifted_count': len(res['drifted']),
        'unmapped_count': len(res['unmapped']),
        'oversold_risk': len([d for d in res['drifted'] if d['diff'] > 0]),
        'understated': len([d for d in res['drifted'] if d['diff'] < 0]),
        'drifted': res['drifted'][:limit],
        'unmapped': res['unmapped'][:50],
        'error': res.get('error'),
    })


@app.route('/maintenance/test_alert_channel', methods=['GET', 'POST'])
@require_shopify_session
def api_test_alert_channel():
    """
    Prove the alert channel can actually deliver, without sending anything.

    Connects to the shop's SMTP host and authenticates, then disconnects. An
    alert path that has never been exercised is not protection — this shop ran
    with no alert address at all and a never-tested sender, so every warning it
    raised went nowhere. Pass ?send=1 to also deliver one real test message.
    """
    shop_url = request.args.get('shop')
    from security_utils import decrypt_val
    to = (get_config('alert_email', '', shop_url=shop_url) or '').strip()
    host = get_config('smtp_host', '', shop_url=shop_url)
    port = int(get_config('smtp_port', 587, shop_url=shop_url) or 587)
    user = get_config('smtp_user', '', shop_url=shop_url)
    raw = get_config('smtp_pass', '', shop_url=shop_url)

    result = {'alert_email': to or None, 'smtp_host': host, 'smtp_port': port,
              'smtp_user': user, 'has_password': bool(raw)}
    if not to:
        result['ok'] = False
        result['reason'] = 'No alert_email configured — alerts would go nowhere.'
        return jsonify(result), 200
    if not (host and user and raw):
        result['ok'] = False
        result['reason'] = 'SMTP host/user/password incomplete.'
        return jsonify(result), 200

    import smtplib
    from email.message import EmailMessage
    try:
        pw = decrypt_val(raw)
        if port == 465:
            smtp = smtplib.SMTP_SSL(host, port, timeout=30)
        else:
            smtp = smtplib.SMTP(host, port, timeout=30)
            smtp.ehlo(); smtp.starttls()
        smtp.login(user, pw)
        result['auth'] = 'ok'
        if request.args.get('send') in ('1', 'true', 'yes'):
            msg = EmailMessage()
            msg['Subject'] = f"[{shop_url}] Storefront monitor test"
            msg['From'] = f"Worthy Storefront Monitor <{user}>"
            msg['To'] = to
            msg.set_content(
                "This is a one-off test of the storefront monitor's alert channel.\n\n"
                "Real alerts are only sent when stock is sitting in an Odoo location the "
                "website does not count, which makes products read as in stock in Odoo and "
                "sold out on the site. At most one email a day.\n")
            smtp.send_message(msg)
            result['sent_to'] = to
        smtp.quit()
        result['ok'] = True
    except Exception as e:
        result['ok'] = False
        result['reason'] = str(e)
    return jsonify(result)


@app.route('/maintenance/reindex_products', methods=['POST'])
@require_shopify_session
def api_reindex_products():
    """
    Nudge Shopify to re-index products that are published and reachable by URL
    but missing from storefront search.

    Shopify rebuilds its search index when a product is updated, and that index
    lags publication unevenly — after one repair run 18 of 20 republished
    products were searchable within the hour and 3 were not, with identical
    title, type, tags, vendor and stock. Re-saving with a fresh published_at is
    a real attribute change, so it registers as an update and re-queues the
    product for indexing. The product stays published throughout; only the
    publish timestamp moves.

    POST body: {"skus": ["R0042", "T0018"]}
    """
    shop_url = request.args.get('shop')
    body = request.get_json(silent=True) or {}
    skus = [s for s in (body.get('skus') or []) if s]
    if not skus:
        return jsonify({'error': 'Provide {"skus": [...]}'}), 400

    touched, missing, failed = [], [], []
    for sku in skus:
        try:
            pid = None
            client = shopify.GraphQL()
            res = json.loads(client.execute(
                '{ productVariants(first: 5, query: "sku:\'%s\'") '
                '{ edges { node { sku product { legacyResourceId } } } } }'
                % sku.replace("'", "\\'")))
            for edge in res.get('data', {}).get('productVariants', {}).get('edges', []):
                node = edge.get('node', {})
                if (node.get('sku') or '').strip() == sku:
                    pid = int(node['product']['legacyResourceId'])
                    break
            if not pid:
                missing.append(sku)
                continue
            prod = shopify.Product.find(pid)
            prod.published_at = datetime.utcnow().isoformat()
            prod.published_scope = 'global'
            if prod.save():
                touched.append(sku)
            else:
                failed.append({'sku': sku, 'errors': str(prod.errors.full_messages())})
        except Exception as e:
            failed.append({'sku': sku, 'error': str(e)})

    log_event('Product Sync', 'Info',
              f"Re-index touch: re-saved {len(touched)} published product(s) missing from "
              f"storefront search ({len(missing)} not found, {len(failed)} failed).",
              shop_url=shop_url)
    return jsonify({'touched': touched, 'not_found': missing, 'failed': failed})


@app.route('/sync/self_heal', methods=['GET', 'POST'])
@require_shopify_session
def trigger_self_heal():
    """Run the storefront self-heal now. Add ?dry=1 to report without repairing."""
    shop_url = request.args.get('shop')
    if request.args.get('dry') in ('1', 'true', 'yes'):
        from services.self_heal import perform_self_heal
        return jsonify(perform_self_heal(shop_url, apply_changes=False))
    job = q_default.enqueue(run_self_heal, shop_url, job_timeout=1800)
    return jsonify({"message": f"Self-Heal Queued (Job ID: {job.id})"})


@app.route('/maintenance/publication_audit', methods=['GET'])
@require_shopify_session
def api_publication_audit():
    """
    READ-ONLY. Lists products that are ACTIVE in the admin but are NOT
    published to the Online Store sales channel, so they exist in Shopify yet
    cannot appear on the storefront.

    This is the state the clearance pass leaves behind: drafting a product
    removes its Online Store publication, and setting status back to 'active'
    does NOT restore it. The product then reads as healthy everywhere the
    merchant looks while being invisible to customers.
    """
    shop_url = request.args.get('shop')
    unpublished, cursor, pages = [], None, 0
    try:
        client = shopify.GraphQL()
        while pages < 40:
            pages += 1
            after = f', after: "{cursor}"' if cursor else ''
            q = """
            { products(first: 250, query: "status:active"%s) {
                pageInfo { hasNextPage endCursor }
                edges { node {
                  legacyResourceId title status onlineStoreUrl totalInventory
                  variants(first: 1) { edges { node { sku } } }
                } } } }
            """ % after
            data = json.loads(client.execute(q)).get('data', {}).get('products', {})
            for e in data.get('edges', []):
                n = e['node']
                if n.get('onlineStoreUrl'):
                    continue
                vs = n.get('variants', {}).get('edges', [])
                unpublished.append({
                    'product_id': n['legacyResourceId'],
                    'title': n['title'],
                    'sku': (vs[0]['node'].get('sku') if vs else None),
                    'inventory': n.get('totalInventory'),
                })
            info = data.get('pageInfo', {})
            if not info.get('hasNextPage'):
                break
            cursor = info.get('endCursor')
    except Exception as e:
        return jsonify({'error': str(e), 'found_so_far': len(unpublished)}), 500

    with_stock = [u for u in unpublished if (u['inventory'] or 0) > 0]
    return jsonify({
        'active_but_unpublished': len(unpublished),
        'of_which_have_stock': len(with_stock),
        'items': unpublished,
    })


@app.route('/maintenance/publication_repair', methods=['POST'])
@require_shopify_session
def api_publication_repair():
    """
    Re-publishes ACTIVE products that lost their Online Store publication.
    Defaults to a DRY RUN. Only products with stock are touched unless
    include_zero_stock is set, so a product that is deliberately hidden and
    empty is never dragged back onto the storefront.

    POST body: {"apply": true, "include_zero_stock": false, "limit": 500}
    """
    shop_url = request.args.get('shop')
    body = request.get_json(silent=True) or {}
    apply_changes = bool(body.get('apply'))
    include_zero = bool(body.get('include_zero_stock'))
    limit = int(body.get('limit') or 500)
    only_skus = set(body.get('skus') or [])

    audit = api_publication_audit()
    payload = audit[0].get_json() if isinstance(audit, tuple) else audit.get_json()
    if 'items' not in payload:
        return jsonify({'error': 'audit failed', 'detail': payload}), 500

    targets = [u for u in payload['items'] if include_zero or (u['inventory'] or 0) > 0]
    # Never re-publish what the hide-from-storefront rule is holding back on purpose.
    from services.stock_visibility import hidden_product_ids
    _held = hidden_product_ids(shop_url)
    targets = [u for u in targets if str(u['product_id']) not in _held]
    if only_skus:
        targets = [u for u in targets if u['sku'] in only_skus]
    targets = targets[:limit]

    if not apply_changes:
        return jsonify({'dry_run': True, 'would_publish': len(targets), 'items': targets})

    published, failed = [], []
    for t in targets:
        try:
            prod = shopify.Product.find(int(t['product_id']))
            prod.published_at = datetime.utcnow().isoformat()
            prod.published_scope = 'global'
            if prod.save():
                published.append(t['sku'] or t['product_id'])
            else:
                failed.append({'sku': t['sku'], 'errors': str(prod.errors.full_messages())})
        except Exception as e:
            failed.append({'sku': t['sku'], 'error': str(e)})

    log_event('Product Sync', 'Success',
              f"Publication repair: re-published {len(published)} active product(s) "
              f"that had lost their Online Store publication ({len(failed)} failed).",
              shop_url=shop_url)
    return jsonify({'dry_run': False, 'published': len(published),
                    'failed': len(failed), 'failed_detail': failed[:20],
                    'published_skus': published})


@app.route('/api/diagnose/stock', methods=['POST'])
@require_shopify_session
def api_diagnose_stock():
    """
    Deep stock diagnostic: given an Odoo product.product ID, returns qty_available,
    all variants under the same template, and raw stock.quant rows.
    POST body: { "odoo_product_id": 74648 }
    """
    shop_url = request.args.get('shop')
    data = request.json or {}
    odoo_product_id = data.get('odoo_product_id')
    sku = data.get('sku')

    if not odoo_product_id and not sku:
        return jsonify({"error": "Provide odoo_product_id or sku"}), 400

    odoo = get_odoo_connection(shop_url)
    if not odoo:
        return jsonify({"error": "Odoo connection failed"}), 500

    try:
        result = {}

        # If only SKU given, resolve to product.product ID(s)
        if sku and not odoo_product_id:
            prods = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                'product.product', 'search_read',
                [[['default_code', '=', sku]]],
                {'fields': ['id', 'name', 'default_code', 'product_tmpl_id', 'active']})
            result['sku_search'] = prods
            if prods:
                odoo_product_id = prods[0]['id']

        if not odoo_product_id:
            return jsonify({"error": "Product not found in Odoo", "detail": result}), 404

        pid = int(odoo_product_id)

        # 1. Read the target product.product
        prod = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
            'product.product', 'read', [[pid]],
            {'fields': ['name', 'default_code', 'active', 'qty_available',
                        'virtual_available', 'sh_is_secondary_unit', 'qty_per_pack',
                        'product_tmpl_id', 'company_id']})
        result['product'] = prod[0] if prod else None

        if not prod:
            return jsonify({"error": f"product.product {pid} not found", "detail": result}), 404

        tmpl_id = prod[0]['product_tmpl_id'][0] if prod[0].get('product_tmpl_id') else None
        result['template_id'] = tmpl_id

        # 2. All product.product variants under the same template
        if tmpl_id:
            variants = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                'product.product', 'search_read',
                [[['product_tmpl_id', '=', tmpl_id]]],
                {'fields': ['id', 'name', 'default_code', 'active',
                            'qty_available', 'virtual_available',
                            'sh_is_secondary_unit', 'qty_per_pack']})
            result['all_variants'] = variants

        # 3. Raw stock.quant rows for this product.product
        quants = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
            'stock.quant', 'search_read',
            [[['product_id', '=', pid]]],
            {'fields': ['location_id', 'quantity', 'reserved_quantity', 'lot_id']})
        result['stock_quants'] = quants

        # 4. Also quants for ALL variants of the template
        if tmpl_id:
            all_variant_ids = [v['id'] for v in result.get('all_variants', [])]
            if all_variant_ids:
                tmpl_quants = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                    'stock.quant', 'read_group',
                    [[['product_id', 'in', all_variant_ids]],
                     ['product_id', 'quantity', 'reserved_quantity'],
                     ['product_id']])
                result['template_quants_by_variant'] = tmpl_quants

        # 5. Verdict: split this product's on-hand stock into what the
        #    connector actually counts for the storefront vs what it drops.
        #    qty_available in Odoo covers EVERY internal location; the sync
        #    counts only `inventory_locations` (child_of) minus
        #    `inventory_locations_exclude`. Anything else is stock the shop
        #    holds but the website can never sell, which is the single most
        #    common cause of "in stock in Odoo, sold out on the site".
        try:
            target_locs = [int(x) for x in (get_config('inventory_locations', [], shop_url=shop_url) or [])]
            exclude_locs = [int(x) for x in (get_config('inventory_locations_exclude', [], shop_url=shop_url) or [])]
            counted = 0.0
            if target_locs:
                cdomain = [['product_id', '=', pid], ['location_id', 'child_of', target_locs]]
                if exclude_locs:
                    cdomain.append(['location_id', 'not in', exclude_locs])
                cgroups = odoo.models.execute_kw(odoo.db, odoo.uid, odoo.password,
                    'stock.quant', 'read_group',
                    [cdomain, ['product_id', 'quantity'], ['product_id']])
                counted = sum(float(g.get('quantity') or 0.0) for g in (cgroups or []))
            on_hand = sum(float(q.get('quantity') or 0.0) for q in quants)
            by_location = {}
            for q in quants:
                loc = q.get('location_id') or [None, '?']
                by_location[loc[1]] = by_location.get(loc[1], 0.0) + float(q.get('quantity') or 0.0)
            result['storefront_stock'] = {
                'counted_by_sync': counted,
                'total_on_hand': on_hand,
                'uncounted': on_hand - counted,
                'target_locations': target_locs,
                'excluded_locations': exclude_locs,
                'by_location': by_location,
            }
        except Exception as e:
            result['storefront_stock'] = {'error': str(e)}

        return jsonify(result)

    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route('/api/jobs/<status>', methods=['GET'])
@require_shopify_session
def api_inspect_jobs(status):
    """
    Returns JSON data for the requested job state (failed, active, pending).
    Limits to 50 items to prevent UI crashes.
    """
    from rq.registry import FailedJobRegistry, StartedJobRegistry
    from utils import q_default, q_critical
    
    data = []
    
    # Check both queues
    for q_name, queue in [('Critical (Fast)', q_critical), ('Default (Slow)', q_default)]:
        job_ids = []
        
        if status == 'failed':
            registry = FailedJobRegistry(queue=queue)
            job_ids = registry.get_job_ids()
        elif status == 'active':
            registry = StartedJobRegistry(queue=queue)
            job_ids = registry.get_job_ids()
        elif status == 'pending':
            job_ids = queue.get_job_ids()
            
        # --- SORTING LOGIC ---
        # 1. Pending: Keep standard order (Oldest/Next-to-run first)
        # 2. Failed/Active: Reverse to show Newest first
        target_ids = job_ids[:50] 
        if status in ['failed', 'active']:
            target_ids = job_ids[-50:] # Grab the LAST 50 (Newest)
            target_ids.reverse()       # Flip them so Newest is at top

        for jid in target_ids:
            try:
                job = queue.fetch_job(jid)
                if not job: continue
                
                # Format arguments nicely
                args_display = str(job.args)
                if len(args_display) > 50: args_display = args_display[:50] + "..."
                
                # Format error (if any)
                error_msg = ""
                if job.exc_info:
                    # Get the last line of the traceback (usually the actual error)
                    error_msg = job.exc_info.strip().split('\n')[-1]

                data.append({
                    'id': job.id,
                    'queue': q_name,
                    'function': job.func_name.split('.')[-1], # Show only function name
                    'args': args_display,
                    'created_at': job.created_at.strftime('%H:%M:%S') if job.created_at else '--',
                    'error': error_msg
                })
            except: pass

    return jsonify({'jobs': data, 'count': len(data)})


@app.route('/api/jobs/<action>/<job_id>', methods=['POST'])
@require_shopify_session
def api_job_action(action, job_id):
    from rq.job import Job
    from utils import conn
    from rq.registry import FailedJobRegistry
    
    try:
        job = Job.fetch(job_id, connection=conn)
    except:
        return jsonify({'success': False, 'message': 'Job not found'})

    try:
        if action == 'retry':
            # Retry a failed job
            job.requeue()
            return jsonify({'success': True, 'message': 'Job Requeued'})
            
        elif action == 'cancel':
            # Delete a pending or failed job
            job.delete()
            return jsonify({'success': True, 'message': 'Job Cancelled/Deleted'})
            
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)})
        
    return jsonify({'success': False, 'message': 'Invalid Action'})

@app.route('/api/jobs/clear_failed', methods=['POST'])
@require_shopify_session
def clear_failed_jobs():
    from utils import q_default, q_critical
    from rq.registry import FailedJobRegistry
    
    total_cleared = 0
    for queue in [q_default, q_critical]:
        registry = FailedJobRegistry(queue=queue)
        for job_id in registry.get_job_ids():
            registry.remove(job_id, delete_job=True)
            total_cleared += 1
        
    return jsonify({'success': True, 'message': f'Cleared {total_cleared} failed jobs (both queues).'})

# ==========================================
#  RATE LIMITING HELPER (Redis-based)
# ==========================================
def _check_rate_limit(identifier, max_attempts=5, window_seconds=900):
    """
    Blocks an IP or identifier after max_attempts failures within window_seconds.
    Returns (allowed: bool, remaining: int)
    Window default: 15 minutes (900s)
    """
    key = f"rate_limit:{identifier}"
    try:
        attempts = conn.get(key)
        count = int(attempts) if attempts else 0
        if count >= max_attempts:
            return False, 0
        return True, max_attempts - count
    except Exception:
        return True, max_attempts  # Fail open — don't block if Redis is down

def _record_failed_attempt(identifier, window_seconds=900):
    """Increments the failure counter for an identifier."""
    key = f"rate_limit:{identifier}"
    try:
        pipe = conn.pipeline()
        pipe.incr(key)
        pipe.expire(key, window_seconds)
        pipe.execute()
    except Exception:
        pass

def _clear_rate_limit(identifier):
    """Clears the failure counter on successful login."""
    try:
        conn.delete(f"rate_limit:{identifier}")
    except Exception:
        pass
        
# ==========================================
#  MULTIPASS LOGIN ROUTES
# ==========================================

def _is_allowed_origin(origin):
    """
    Checks if the request origin belongs to a known active shop.
    Supports both myshopify.com domains and custom storefront domains.
    """
    if not origin:
        return False
    try:
        # Strip protocol to get bare domain
        bare_origin = origin.replace('https://', '').replace('http://', '').rstrip('/')

        # Check against all active shops in DB
        active_shops = Shop.query.filter_by(is_active=True).all()
        for shop in active_shops:
            # Match myshopify domain directly
            if shop.shop_url and bare_origin == shop.shop_url:
                return True
            # Match any custom domain configured for this shop
            custom_domain = get_config('custom_storefront_domain', None, shop_url=shop.shop_url)
            if custom_domain:
                bare_custom = custom_domain.replace('https://', '').replace('http://', '').rstrip('/')
                if bare_origin == bare_custom or bare_origin == f"www.{bare_custom}":
                    return True
        return False
    except Exception:
        return False


def _multipass_cors(response):
    origin = request.headers.get('Origin', '')
    if _is_allowed_origin(origin):
        response.headers['Access-Control-Allow-Origin'] = origin
    response.headers['Access-Control-Allow-Methods'] = 'POST, GET, OPTIONS'
    response.headers['Access-Control-Allow-Headers'] = 'Content-Type'
    response.headers['Vary'] = 'Origin'
    return response

@app.route('/multipass/login', methods=['POST', 'OPTIONS'])
def multipass_login():
    if request.method == 'OPTIONS':
        return _multipass_cors(jsonify({}))

    data = request.get_json(silent=True) or request.form
    shop_url  = data.get('shop_url') or data.get('shop')
    odoo_id   = data.get('odoo_id', '').strip()
    password  = data.get('password', '')
    return_to = (data.get('return_to') or '/account').strip() or '/account'

    if not shop_url:
        return _multipass_cors(jsonify({'success': False, 'error': 'Missing shop_url'})), 400

    # Rate limiting — keyed by IP + odoo_id to prevent brute force
    client_ip = request.headers.get('X-Forwarded-For', request.remote_addr or 'unknown').split(',')[0].strip()
    rate_key = f"{client_ip}:{odoo_id}"
    allowed, remaining = _check_rate_limit(rate_key)

    if not allowed:
        log_event('Multipass', 'Warning',
            f"Rate limit hit for Odoo ID {odoo_id} from {client_ip}",
            shop_url=shop_url)
        return _multipass_cors(jsonify({
            'success': False,
            'error': 'Too many failed attempts. Please wait 15 minutes and try again.'
        })), 429

    try:
        from services.multipass import do_multipass_login
        success, result = do_multipass_login(odoo_id, password, shop_url, return_to)

        if success:
            _clear_rate_limit(rate_key)  # Reset counter on success
            return _multipass_cors(jsonify({'success': True, 'redirect_url': result}))
        else:
            _record_failed_attempt(rate_key)  # Increment counter on failure
            return _multipass_cors(jsonify({'success': False, 'error': result}))

    except Exception as e:
        log_event('Multipass', 'Error', f"Login route error: {e}", shop_url=shop_url)
        return _multipass_cors(jsonify({'success': False, 'error': 'Unexpected error. Please try again.'})), 500


@app.route('/multipass/reset/request', methods=['POST', 'OPTIONS'])
def multipass_reset_request():
    if request.method == 'OPTIONS':
        return _multipass_cors(jsonify({}))
    data       = request.get_json(silent=True) or request.form
    shop_url   = data.get('shop_url') or data.get('shop')
    identifier = (data.get('identifier') or data.get('odoo_id') or '').strip()
    if not shop_url or not identifier:
        return _multipass_cors(jsonify({'success': False, 'error': 'Missing identifier or shop'})), 400
    try:
        from services.multipass import request_password_setup
        ok, msg = request_password_setup(identifier, shop_url)
        return _multipass_cors(jsonify({'success': ok, 'message': msg}))
    except Exception as e:
        return _multipass_cors(jsonify({'success': False, 'error': str(e)})), 500


@app.route('/multipass/set-password', methods=['POST', 'OPTIONS'])
def multipass_set_password_json():
    if request.method == 'OPTIONS':
        return _multipass_cors(jsonify({}))
    data     = request.get_json(silent=True) or {}
    token    = data.get('token', '').strip()
    password = data.get('password', '').strip()
    confirm  = data.get('confirm_password', '').strip()
    if not token:
        return _multipass_cors(jsonify({'success': False, 'error': 'Missing token.'})), 400
    if not password:
        return _multipass_cors(jsonify({'success': False, 'error': 'Please enter a password.'})), 400
    if password != confirm:
        return _multipass_cors(jsonify({'success': False, 'error': 'Passwords do not match.'}))
    try:
        from services.multipass import set_customer_password
        ok, msg = set_customer_password(token, password)
        return _multipass_cors(jsonify({'success': ok, 'message': msg if ok else None, 'error': msg if not ok else None}))
    except Exception as e:
        return _multipass_cors(jsonify({'success': False, 'error': 'Unexpected error. Please try again.'})), 500


@app.route('/multipass/admin/send-setup-emails', methods=['POST'])
@require_shopify_session
def multipass_admin_send_setup():
    shop_url = request.args.get('shop')
    try:
        from services.multipass import send_setup_emails_to_all
        job = q_default.enqueue(send_setup_emails_to_all, shop_url, job_timeout=3600)
        return jsonify({'success': True, 'message': f'Queued setup email job (ID: {job.id[:8]}...). Check Live Logs.'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/multipass/admin/test-setup-email', methods=['POST'])
@require_shopify_session
def multipass_admin_test_setup_email():
    shop_url = request.args.get('shop')
    data = request.get_json(silent=True) or {}
    odoo_id = data.get('odoo_id')
    if not odoo_id:
        return jsonify({'success': False, 'message': 'odoo_id is required.'}), 400
    force_type = data.get('force_type')  # 'existing', 'new', or omit for auto-detect
    force_existing = True if force_type == 'existing' else (False if force_type == 'new' else None)
    try:
        from services.multipass import send_test_setup_email
        ok, msg = send_test_setup_email(int(odoo_id), shop_url, force_existing=force_existing)
        return jsonify({'success': ok, 'message': msg}), 200 if ok else 400
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


# ==========================================
#  METAFIELD MANUAL REFRESH ENDPOINT
# ==========================================
@app.route('/api/metafields/refresh', methods=['POST'])
@require_shopify_session
def api_refresh_metafields():
    shop_url = request.args.get('shop')
    try:
        from services.products import refresh_metafields_for_shop
        job = q_default.enqueue(refresh_metafields_for_shop, shop_url, job_timeout=3600)
        return jsonify({'success': True, 'message': f'Metafield refresh queued (Job ID: {job.id[:8]}...). Check Live Logs for progress.'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


# ==========================================
#  HIDE FROM STOREFRONT (sold out / not yet received)
# ==========================================
@app.route('/api/stock_visibility/status', methods=['GET'])
@require_shopify_session
def api_stock_visibility_status():
    shop_url = request.args.get('shop')
    from services.stock_visibility import (get_settings, get_hidden, REASON_LABELS,
                                           LAST_RUN_KEY, PREVIEW_KEY, MAX_HIDE_PER_RUN)
    hidden = get_hidden(shop_url)
    items = [{'product_id': pid, 'sku': e.get('sku'), 'title': e.get('title'),
              'reason': REASON_LABELS.get(e.get('reason'), e.get('reason')), 'since': e.get('since')}
             for pid, e in hidden.items() if not e.get('staff_override')]
    items.sort(key=lambda i: (i['reason'] or '', (i['title'] or '').lower()))
    overrides = [{'product_id': pid, 'sku': e.get('sku'), 'title': e.get('title')}
                 for pid, e in hidden.items() if e.get('staff_override')]
    return jsonify({'settings': get_settings(shop_url), 'hidden': items, 'staff_shown': overrides,
                    'last_run': get_config(LAST_RUN_KEY, None, shop_url=shop_url),
                    'preview': get_config(PREVIEW_KEY, None, shop_url=shop_url),
                    'cap': MAX_HIDE_PER_RUN})


@app.route('/api/stock_visibility/settings', methods=['POST'])
@require_shopify_session
def api_stock_visibility_settings():
    """Save the two switches and apply at once (switching off shows this rule's products again)."""
    shop_url = request.args.get('shop')
    body = request.get_json(silent=True) or {}
    from services.stock_visibility import CFG_SOLD_OUT, CFG_NOT_RECEIVED, get_settings
    before = get_settings(shop_url)
    sold_out, not_received = bool(body.get('sold_out')), bool(body.get('not_received'))
    set_config(CFG_SOLD_OUT, sold_out, shop_url=shop_url)
    set_config(CFG_NOT_RECEIVED, not_received, shop_url=shop_url)
    log_event('Settings', 'Info',
              f"Hide from storefront: sold out {'ON' if sold_out else 'OFF'}, "
              f"not yet received {'ON' if not_received else 'OFF'}.", shop_url=shop_url)
    if before != {'sold_out': sold_out, 'not_received': not_received}:
        start_stock_visibility(shop_url, source='switch changed')
    return jsonify({'success': True})


@app.route('/api/stock_visibility/apply', methods=['POST'])
@require_shopify_session
def api_stock_visibility_apply():
    shop_url = request.args.get('shop')
    start_stock_visibility(shop_url, source='apply now')
    return jsonify({'success': True, 'message': 'Running now. The list updates in a minute or two.'})


@app.route('/api/stock_visibility/preview', methods=['POST'])
@require_shopify_session
def api_stock_visibility_preview():
    """Dry run: counts what each rule would hide right now. Changes nothing."""
    shop_url = request.args.get('shop')
    start_stock_visibility(shop_url, dry_run=True, source='preview')
    return jsonify({'success': True, 'message': 'Checking now. Nothing will change. Results show in a minute or two.'})


# ==========================================
#  SUPPORT EMAIL ENDPOINT (Namecheap)
# ==========================================
@app.route('/api/support/send', methods=['POST'])
def send_support_email():
    try:
        # 1. Security & Data Check
        shop_url = request.args.get('shop')
        data = request.json
        user_email = data.get('email')
        ticket_subject = data.get('subject')
        message_body = data.get('message')

        if not shop_url or not user_email or not message_body:
            return jsonify({'success': False, 'error': 'Missing required fields'}), 400

        # 2. Email Configuration
        from utils import SMTP_SERVER, SMTP_PORT, SMTP_FROM, SMTP_PASSWORD
        SENDER_EMAIL    = SMTP_FROM
        SENDER_PASSWORD = SMTP_PASSWORD
        RECIPIENT_EMAIL = SMTP_FROM

        # 3. Format the Email Content
        full_subject = f"[{shop_url}] Support: {ticket_subject}"
        
        email_content = f"""
        New Support Request
        -------------------
        Shop: {shop_url}
        User Email: {user_email}
        Subject: {ticket_subject}
        
        Message:
        {message_body}
        
        -------------------
        Sent via Odoo Connector App
        """

        # 4. Construct the Message Object
        msg = EmailMessage()
        msg.set_content(email_content)
        msg['Subject'] = full_subject
        msg['From'] = SENDER_EMAIL
        msg['To'] = RECIPIENT_EMAIL
        
        # If the user provided a valid email, set it as Reply-To
        # so you can just hit "Reply" in your inbox.
        msg['Reply-To'] = user_email

        # 5. Send via Namecheap SMTP (SSL)
        print(f"📨 Attempting to send email to {RECIPIENT_EMAIL}...")
        
        with smtplib.SMTP_SSL(SMTP_SERVER, SMTP_PORT) as smtp:
            smtp.login(SENDER_EMAIL, SENDER_PASSWORD)
            smtp.send_message(msg)

        print(f"✅ Email sent successfully!")
        return jsonify({'success': True, 'message': 'Support request sent.'})

    except Exception as e:
        print(f"❌ SMTP Error: {e}")
        # Return success=False so the frontend shows the red X toast
        return jsonify({'success': False, 'error': str(e)}), 500

# Start scheduler thread
# t = threading.Thread(target=run_schedule, daemon=True)
# t.start()

# ---------------------------------------------------------------------------
# ADMIN: remap a CustomerMap entry (e.g. after a Shopify customer merge)
# POST /admin/remap-customer
# Header: X-Admin-Key: <FLASK_SECRET_KEY>
# Body: { "shop_url", "old_shopify_id", "new_shopify_id", "odoo_partner_id", "email" }
# ---------------------------------------------------------------------------
@app.route('/admin/remap-customer', methods=['POST'])
def admin_remap_customer():
    key = request.headers.get('X-Admin-Key', '')
    if not key or key != os.getenv('FLASK_SECRET_KEY'):
        return jsonify({'error': 'Unauthorized'}), 401

    data = request.json or {}
    shop_url       = data.get('shop_url')
    old_id         = str(data.get('old_shopify_id', ''))
    new_id         = str(data.get('new_shopify_id', ''))
    odoo_partner_id = data.get('odoo_partner_id')
    email          = data.get('email', '').strip()

    if not all([shop_url, new_id, odoo_partner_id]):
        return jsonify({'error': 'shop_url, new_shopify_id and odoo_partner_id are required'}), 400

    try:
        deleted = 0
        # Remove any stale entries for both the old and new shopify IDs
        for sid in filter(None, [old_id, new_id]):
            rows = CustomerMap.query.filter_by(shop_url=shop_url, shopify_customer_id=sid).all()
            for row in rows:
                db.session.delete(row)
                deleted += 1

        # Insert the canonical mapping for the surviving Shopify customer ID
        db.session.add(CustomerMap(
            shop_url=shop_url,
            shopify_customer_id=new_id,
            odoo_partner_id=int(odoo_partner_id),
            email=email or None
        ))
        db.session.commit()
        return jsonify({'success': True, 'deleted_old_rows': deleted, 'mapped': {'shopify_id': new_id, 'odoo_partner_id': odoo_partner_id, 'email': email}})
    except Exception as e:
        db.session.rollback()
        return jsonify({'error': str(e)}), 500


# ---------------------------------------------------------------------------
# ADMIN: migrate legacy non-expiring Shopify tokens to expiring ones
# POST /admin/migrate-expiring-tokens
# Header: X-Admin-Key: <FLASK_SECRET_KEY>
# Body: { "shop_url": "x.myshopify.com" }  (omit for every active legacy shop)
# Does nothing unless SHOPIFY_MIGRATE_LEGACY_TOKENS=1. Never returns tokens.
# ---------------------------------------------------------------------------
@app.route('/admin/migrate-expiring-tokens', methods=['POST'])
def admin_migrate_expiring_tokens():
    key = request.headers.get('X-Admin-Key', '')
    expected = os.getenv('FLASK_SECRET_KEY') or ''
    if not key or not expected or not hmac.compare_digest(key, expected):
        return jsonify({'error': 'Unauthorized'}), 401
    if not shopify_tokens.legacy_migration_enabled():
        return jsonify({'error': 'SHOPIFY_MIGRATE_LEGACY_TOKENS is off'}), 409
    data = request.get_json(silent=True) or {}
    shop_url = (data.get('shop_url') or '').strip()
    if shop_url:
        results = [shopify_tokens.migrate_legacy_token(shop_url)]
    else:
        results = shopify_tokens.migrate_all_legacy_tokens()
    return jsonify({'results': results})


def _start_scheduler_thread():
    """Launch run_schedule() in a daemon thread inside gunicorn.
    Replaces the separate clock.py process, saving ~150 MB RSS.
    Only starts when RUN_SCHEDULER env var is set (set in Render start cmd)."""
    if not os.environ.get('RUN_SCHEDULER'):
        return
    import threading

    def _loop():
        import time as _t
        _t.sleep(5)
        try:
            run_schedule()
        except Exception as e:
            print(f"Scheduler thread crashed: {e}")

    t = threading.Thread(target=_loop, daemon=True)
    t.start()
    print("🕒 Scheduler thread started (in-process)")

_start_scheduler_thread()


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=10000)
