import time

from ..interfaces.ETLJobBase import ETLJobBase
from ..utils.backoff import next_retry_at
from ..utils.idempotency import make_key
from ..utils.timeutils import now_tz


class SamplePushOrdersProcessor(ETLJobBase):
    """
    Example ETL job processor for pushing sample orders.

    If this job needs to open a new connection to another database or file (specific to this job),
    it should be done in the __init__ method and stored as an instance variable (e.g., self.extra_conn).
    Be sure to close any such resources in the appropriate cleanup method (e.g., __exit__ or finish).
    """
    def process(self):
        request_batch_id = ETLJobBase.generate_uuid()
        # ======================================================================
        # logging the request batch
        # ======================================================================
        request_json = {"orders": [0, 1, 2]}
        response_json = None
        http_status = None
        attempt_group = 1

        self.repo.insert_request_batch(
            conn=self.conn,
            request_batch_id=request_batch_id,
            run_id=self.run_id,
            job_id=self.job_id,
            attempt_group=attempt_group,
            request_json=request_json,
            response_json=response_json,
            http_status=http_status,
        )
        # ======================================================================

        # ======================================================================
        # Process each order, collect attempts for bulk insert
        # ======================================================================
        attempts = []
        states = []
        batch_size = 1000
        for i in range(3):
            attempt, state = self.process_order(i, request_batch_id)
            attempts.append(attempt)
            states.append(state)
            if len(attempts) >= batch_size:
                self.repo.insert_attempts_bulk(self.conn, attempts)
                self.repo.upsert_states_bulk(self.conn, states)
                attempts.clear()
                states.clear()
        # Insert any remaining attempts and states
        if attempts:
            self.repo.insert_attempts_bulk(self.conn, attempts)
        if states:
            self.repo.upsert_states_bulk(self.conn, states)
        # ======================================================================

    def process_order(self, i, request_batch_id):
        order_id = str(i)
        self.logger.info(f"Processing step {i+1}/3")
        idempotency_key = make_key(order_id=str(i), job_code=self.job_code)
        if i == 2:
            outcome = "failed"
            error_class = "retryable"
            http_status = 503
            error_code = "UPSTREAM_UNAVAILABLE"
            error_message = "Service temporarily unavailable"
        else:
            outcome = "success"
            error_class = None
            http_status = 200
            error_code = None
            error_message = None
        attempt_key = ETLJobBase.generate_uuid()
        attempt_no = 1

        # Collect attempt data for bulk insert
        attempt = {
            'attempt_key': attempt_key,
            'run_id': self.run_id,
            'job_id': self.job_id,
            'request_batch_id': request_batch_id,
            'idempotency_key': idempotency_key,
            'attempt_no': attempt_no,
            'http_status': http_status,
            'outcome': outcome,
            'error_class': error_class,
            'error_code': error_code,
            'error_message': error_message,
        }

        nra = None
        if outcome != "success" and error_class == "retryable" and attempt_no < self.max_attempt:
            nra = next_retry_at(
                now=now_tz().replace(tzinfo=None),
                attempt_no=attempt_no + 1,
                interval_type=self.interval_type,
                interval_value=self.interval_value,
                multiplier=self.interval_multiplier,
            )

        # Prepare state data for bulk upsert
        state = {
            'idempotency_key': idempotency_key,
            'job_id': self.job_id,
            'order_id': order_id,
            'status': "success" if outcome == "success" else "failed",
            'attempt_no': attempt_no,
            'next_retry_at': nra,
            'last_run_id': self.run_id,
            'last_error_code': error_code,
            'last_error_msg': error_message,
            'max_attempt': self.max_attempt,
            'interval_type': self.interval_type,
            'interval_value': self.interval_value,
            'interval_multiplier': self.interval_multiplier,
        }
        time.sleep(1)
        return attempt, state
