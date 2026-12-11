from flask_sqlalchemy import SQLAlchemy
from datetime import datetime
from security_utils import encrypt_val, decrypt_val # Import helpers

db = SQLAlchemy()

class Shop(db.Model):
    __tablename__ = 'shop'
    id = db.Column(db.Integer, primary_key=True)
    shop_url = db.Column(db.String(255), unique=True, nullable=False)
    access_token = db.Column(db.String(255), nullable=False)
    # Expiring offline tokens (shopify_tokens.py). All NULL for a legacy shop
    # holding a non-expiring token, which keeps working exactly as before.
    access_token_expires_at = db.Column(db.DateTime, nullable=True)
    refresh_token_enc = db.Column(db.String(500), nullable=True)  # Fernet, like odoo_password_enc
    refresh_token_expires_at = db.Column(db.DateTime, nullable=True)
    odoo_url = db.Column(db.String(255))
    odoo_db = db.Column(db.String(255))
    odoo_username = db.Column(db.String(255))
    last_inventory_sync_success = db.Column(db.DateTime)
    last_order_sync_success = db.Column(db.DateTime)
    last_return_sync_success = db.Column(db.DateTime)
     # --- ADD THESE BILLING COLUMNS ---
    charge_id = db.Column(db.String(255), nullable=True)
    plan_name = db.Column(db.String(100), nullable=True)
    # ---------------------------------
    
    # STORE ENCRYPTED PASSWORD
    odoo_password_enc = db.Column(db.String(500)) 

    sync_start_date = db.Column(db.String(20), default='2000-01-01')

    # Helper property to handle encryption automatically
    @property
    def odoo_password(self):
        return decrypt_val(self.odoo_password_enc)

    @odoo_password.setter
    def odoo_password(self, value):
        self.odoo_password_enc = encrypt_val(value)

    @property
    def refresh_token(self):
        return decrypt_val(self.refresh_token_enc)

    @refresh_token.setter
    def refresh_token(self, value):
        self.refresh_token_enc = encrypt_val(value)

    odoo_company_id = db.Column(db.Integer, default=1)
    is_active = db.Column(db.Boolean, default=True)
    install_date = db.Column(db.DateTime, default=datetime.utcnow)

class ProductMap(db.Model):
    __tablename__ = 'product_map'
    __table_args__ = (
        db.UniqueConstraint('shop_url', 'sku', name='uq_product_map_shop_sku'),
    )
    id = db.Column(db.Integer, primary_key=True)
    shop_url = db.Column(db.String(255), index=True, nullable=False)
    shopify_variant_id = db.Column(db.String(50), nullable=False)
    odoo_product_id = db.Column(db.Integer, nullable=False)
    sku = db.Column(db.String(50), index=True)
    last_synced_at = db.Column(db.DateTime, default=datetime.utcnow)
    image_hash = db.Column(db.String(32), nullable=True)

class ClearanceMirror(db.Model):
    """
    Bridges a base product to its auto-managed Clearance mirror in Shopify.

    The connector shows normal (Pick/Bulk) stock on the base product and the
    Clearance + Damaged stock on a separate '{sku}{suffix}' mirror product so
    it can carry its own discounted price and live only in the Clearance
    collection. One row per base SKU per shop. Caches the mirror's Shopify IDs
    so each sync avoids re-looking them up, and lets the sync zero-out / draft
    mirrors whose clearance stock has dropped to 0.
    """
    __tablename__ = 'clearance_mirror'
    __table_args__ = (
        db.UniqueConstraint('shop_url', 'base_sku', name='uq_clearance_mirror_shop_sku'),
    )
    id                    = db.Column(db.Integer, primary_key=True)
    shop_url              = db.Column(db.String(255), index=True, nullable=False)
    base_sku              = db.Column(db.String(50), index=True, nullable=False)
    clr_sku               = db.Column(db.String(60), nullable=False)
    odoo_product_id       = db.Column(db.Integer, nullable=False)
    shopify_product_id    = db.Column(db.String(50), nullable=True)
    shopify_variant_id    = db.Column(db.String(50), nullable=True)
    inventory_item_id     = db.Column(db.String(50), nullable=True)
    last_qty              = db.Column(db.Integer, default=0)
    is_active             = db.Column(db.Boolean, default=True)
    # Base (normal) product lifecycle: when a product has clearance stock but
    # zero normal stock, the connector drafts the normal product so only the
    # clearance mirror is buyable, then re-activates it when normal stock
    # returns or clearance runs out. base_drafted records that WE drafted it —
    # so a product the merchant drafted for another reason is never touched.
    base_shopify_product_id = db.Column(db.String(50), nullable=True)
    base_drafted          = db.Column(db.Boolean, default=False)
    last_synced_at        = db.Column(db.DateTime, default=datetime.utcnow)
    # Manual price override: when set, the clearance sync's tiered-discount
    # calculation is skipped for this SKU and this price is used instead —
    # set/changed from the dashboard, survives every future sync untouched
    # until cleared (set back to NULL).
    manual_price          = db.Column(db.Numeric(10, 2), nullable=True)

class ClearanceSelection(db.Model):
    """A product staff hand-picked for clearance (services/clearance_manual.py).
    While the row exists the product sells only as its clearance copy."""
    __tablename__ = 'clearance_selection'
    __table_args__ = (
        db.UniqueConstraint('shop_url', 'base_sku', name='uq_clearance_selection_shop_sku'),
    )
    id           = db.Column(db.Integer, primary_key=True)
    shop_url     = db.Column(db.String(255), index=True, nullable=False)
    base_sku     = db.Column(db.String(50), index=True, nullable=False)
    title        = db.Column(db.String(255), nullable=True)
    discount_pct = db.Column(db.Float, nullable=False)
    best_before  = db.Column(db.String(10), nullable=True)
    status       = db.Column(db.String(20), default='pending')
    added_at     = db.Column(db.DateTime, default=datetime.utcnow)

class CustomerMap(db.Model):
    __tablename__ = 'customer_map'
    id = db.Column(db.Integer, primary_key=True)
    shop_url = db.Column(db.String(255), index=True, nullable=False) # SECURITY
    shopify_customer_id = db.Column(db.String(50), nullable=False)
    odoo_partner_id = db.Column(db.Integer, nullable=False)
    email = db.Column(db.String(100), index=True)
    # --- MULTIPASS LOGIN ---
    # Stores a bcrypt/werkzeug hash of the customer's self-set password.
    # Never stores plaintext. Null = password not yet set.
    password_hash = db.Column(db.String(255), nullable=True)
    # One-time token emailed to the customer for password set/reset
    reset_token = db.Column(db.String(100), nullable=True, index=True)
    reset_token_expires = db.Column(db.DateTime, nullable=True)

class SyncLog(db.Model):
    __tablename__ = 'sync_logs'
    id = db.Column(db.Integer, primary_key=True)
    shop_url = db.Column(db.String(255), index=True) # SECURITY (Logs isolate by shop)
    timestamp = db.Column(db.DateTime, default=datetime.utcnow)
    entity = db.Column(db.String(50)) 
    status = db.Column(db.String(20)) 
    message = db.Column(db.Text)

class AppSetting(db.Model):
    __tablename__ = 'app_settings'
    # COMPOSITE PRIMARY KEY: Settings are unique PER SHOP
    shop_url = db.Column(db.String(255), primary_key=True) 
    key = db.Column(db.String(50), primary_key=True)
    value = db.Column(db.Text)

class ProcessedOrder(db.Model):
    __tablename__ = 'processed_orders'
    # Composite primary key — scoped per tenant for multi-tenant safety
    shopify_id = db.Column(db.String(50), primary_key=True)
    shop_url   = db.Column(db.String(255), primary_key=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

class SyncHealth(db.Model):
    __tablename__ = 'sync_health'
    __table_args__ = (
        db.UniqueConstraint('shop_url', 'entity', name='uq_sync_health'),
    )
    id                  = db.Column(db.Integer, primary_key=True)
    shop_url            = db.Column(db.String(255), index=True, nullable=False)
    entity              = db.Column(db.String(50), nullable=False)
    last_success_at     = db.Column(db.DateTime, nullable=True)
    last_attempt_at     = db.Column(db.DateTime, nullable=True)
    consecutive_failures = db.Column(db.Integer, default=0)
    last_error          = db.Column(db.Text, nullable=True)

class FailedSyncOrder(db.Model):
    __tablename__ = 'failed_sync_orders'
    __table_args__ = (
        db.UniqueConstraint('shop_url', 'shopify_id', name='uq_failed_sync_order'),
    )
    id              = db.Column(db.Integer, primary_key=True)
    shop_url        = db.Column(db.String(255), index=True, nullable=False)
    shopify_id      = db.Column(db.String(50), nullable=False)
    order_data      = db.Column(db.Text, nullable=False)
    last_attempt_at = db.Column(db.DateTime, default=datetime.utcnow)
    attempt_count   = db.Column(db.Integer, default=0)
    last_error      = db.Column(db.Text)
