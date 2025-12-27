from celery_app import app
from config import get_db_connection, release_db_connection, s3_client, S3_BUCKET
from services.shopify_service import ShopifyService
from services.export_service import ExportService
from datetime import datetime
import logging

logger = logging.getLogger(__name__)

@app.task(bind=True, name='tasks.export_products')
def export_products(self, job_id: str, shop: str, access_token: str, params: dict):
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "UPDATE jobs SET status = %s, updated_at = CURRENT_TIMESTAMP WHERE id = %s",
            ('processing', job_id)
        )
        conn.commit()
        cur.close()
        
        with ShopifyService(shop, access_token) as shopify_service:
            self.update_state(state='PROGRESS', meta={'status': 'Fetching products from Shopify'})
            
            products = shopify_service.get_products()
            
            self.update_state(state='PROGRESS', meta={'status': f'Exporting {len(products)} products'})
            
            csv_content = ExportService.products_to_csv(products)
            
            filename = f"products_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
            s3_key = f"exports/{shop}/{filename}"
            
            s3_client.put_object(
                Bucket=S3_BUCKET,
                Key=s3_key,
                Body=csv_content,
                ContentType='text/csv'
            )
            
            file_url = s3_client.generate_presigned_url(
                'get_object',
                Params={'Bucket': S3_BUCKET, 'Key': s3_key},
                ExpiresIn=86400
            )
            
            cur = conn.cursor()
            cur.execute(
                """UPDATE jobs SET status = %s, completed_at = CURRENT_TIMESTAMP, 
                   file_url = %s, total_items = %s, metadata = %s 
                   WHERE id = %s""",
                ('completed', file_url, len(products), 
                 '{"file_key": "' + s3_key + '", "filename": "' + filename + '"}', job_id)
            )
            conn.commit()
            cur.close()
            
        return {'status': 'completed', 'file_url': file_url}
        
    except Exception as e:
        logger.error(f"Export products failed: {str(e)}")
        cur = conn.cursor()
        cur.execute(
            "UPDATE jobs SET status = %s, error_message = %s, updated_at = CURRENT_TIMESTAMP WHERE id = %s",
            ('failed', str(e), job_id)
        )
        conn.commit()
        cur.close()
        raise
    finally:
        release_db_connection(conn)

@app.task(bind=True, name='tasks.export_customers')
def export_customers(self, job_id: str, shop: str, access_token: str, params: dict):
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "UPDATE jobs SET status = %s, updated_at = CURRENT_TIMESTAMP WHERE id = %s",
            ('processing', job_id)
        )
        conn.commit()
        cur.close()
        
        with ShopifyService(shop, access_token) as shopify_service:
            self.update_state(state='PROGRESS', meta={'status': 'Fetching customers from Shopify'})
            
            customers = shopify_service.get_customers()
            
            self.update_state(state='PROGRESS', meta={'status': f'Exporting {len(customers)} customers'})
            
            csv_content = ExportService.customers_to_csv(customers)
            
            filename = f"customers_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
            s3_key = f"exports/{shop}/{filename}"
            
            s3_client.put_object(
                Bucket=S3_BUCKET,
                Key=s3_key,
                Body=csv_content,
                ContentType='text/csv'
            )
            
            file_url = s3_client.generate_presigned_url(
                'get_object',
                Params={'Bucket': S3_BUCKET, 'Key': s3_key},
                ExpiresIn=86400
            )
            
            cur = conn.cursor()
            cur.execute(
                """UPDATE jobs SET status = %s, completed_at = CURRENT_TIMESTAMP, 
                   file_url = %s, total_items = %s, metadata = %s 
                   WHERE id = %s""",
                ('completed', file_url, len(customers), 
                 '{"file_key": "' + s3_key + '", "filename": "' + filename + '"}', job_id)
            )
            conn.commit()
            cur.close()
            
        return {'status': 'completed', 'file_url': file_url}
        
    except Exception as e:
        logger.error(f"Export customers failed: {str(e)}")
        cur = conn.cursor()
        cur.execute(
            "UPDATE jobs SET status = %s, error_message = %s, updated_at = CURRENT_TIMESTAMP WHERE id = %s",
            ('failed', str(e), job_id)
        )
        conn.commit()
        cur.close()
        raise
    finally:
        release_db_connection(conn)

@app.task(bind=True, name='tasks.export_orders')
def export_orders(self, job_id: str, shop: str, access_token: str, params: dict):
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "UPDATE jobs SET status = %s, updated_at = CURRENT_TIMESTAMP WHERE id = %s",
            ('processing', job_id)
        )
        conn.commit()
        cur.close()
        
        with ShopifyService(shop, access_token) as shopify_service:
            self.update_state(state='PROGRESS', meta={'status': 'Fetching orders from Shopify'})
            
            orders = shopify_service.get_orders(status=params.get('status', 'any'))
            
            self.update_state(state='PROGRESS', meta={'status': f'Exporting {len(orders)} orders'})
            
            csv_content = ExportService.orders_to_csv(orders)
            
            filename = f"orders_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
            s3_key = f"exports/{shop}/{filename}"
            
            s3_client.put_object(
                Bucket=S3_BUCKET,
                Key=s3_key,
                Body=csv_content,
                ContentType='text/csv'
            )
            
            file_url = s3_client.generate_presigned_url(
                'get_object',
                Params={'Bucket': S3_BUCKET, 'Key': s3_key},
                ExpiresIn=86400
            )
            
            cur = conn.cursor()
            cur.execute(
                """UPDATE jobs SET status = %s, completed_at = CURRENT_TIMESTAMP, 
                   file_url = %s, total_items = %s, metadata = %s 
                   WHERE id = %s""",
                ('completed', file_url, len(orders), 
                 '{"file_key": "' + s3_key + '", "filename": "' + filename + '"}', job_id)
            )
            conn.commit()
            cur.close()
            
        return {'status': 'completed', 'file_url': file_url}
        
    except Exception as e:
        logger.error(f"Export orders failed: {str(e)}")
        cur = conn.cursor()
        cur.execute(
            "UPDATE jobs SET status = %s, error_message = %s, updated_at = CURRENT_TIMESTAMP WHERE id = %s",
            ('failed', str(e), job_id)
        )
        conn.commit()
        cur.close()
        raise
    finally:
        release_db_connection(conn)
