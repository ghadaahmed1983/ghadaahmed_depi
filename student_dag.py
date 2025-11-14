from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import logging

logger = logging.getLogger("airflow.task")

default_args = {
    'owner': 'ghada',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def extract_students(**kwargs):
    ti = kwargs['ti']
    logger.info("start extraction:")
    students = ['ahmed', 'ali', 'hamza', 'younis']
    
    # استخدمي XCom مباشرة بدون return
    ti.xcom_push(key='students', value=students)
    logger.info("Extracted students: " + str(students))

def process_students(**kwargs):
    ti = kwargs['ti']
    # اجيبي البيانات من الـXCom
    students = ti.xcom_pull(task_ids='extract_students', key='students')
    logger.info(f"Received students: {students}")
    
    processed_students = [student.upper() for student in students]
    # خزني في XCom بدون return
    ti.xcom_push(key='processed_students', value=processed_students)
    logger.info("Processed students: " + str(processed_students))

def print_summary(**kwargs):
    ti = kwargs['ti']
    processed_students = ti.xcom_pull(task_ids='process_students', key='processed_students')
    
    logger.info("****** Students Summary ******")
    for student in processed_students:
        logger.info(student)
    ti.xcom_push(key='summary', value=processed_students)  # 👈 هي دي الإضافة
    return "Print completed"

with DAG(
    'student_processing_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['xcom_demo']
) as dag:
    
    extract_task = PythonOperator(
        task_id='extract_students',
        python_callable=extract_students
    )

    process_task = PythonOperator(
        task_id='process_students', 
        python_callable=process_students
    )

    print_task = PythonOperator(
        task_id='print_summary',
        python_callable=print_summary
    )

    extract_task >> process_task >> print_task