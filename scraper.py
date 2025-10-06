from datetime import timedelta, datetime
import logging 
import os
from datetime import timedelta
import pandas as pd
from airflow import DAG, ti_deps
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import numpy as np
from selenium.webdriver.common.by import By
from selenium import webdriver
import time
from selenium.webdriver.common.action_chains import ActionChains
from airflow.providers.mysql.hooks.mysql import *
import shutil



default_args = {
    'owner' : 'P.T. Data Engineering',
    'retries' : 5,
    'retry_delay' : timedelta(minutes=10)
} 

CSV_TEMP = "/shared/data_gov"

def scraping():

    chrome_options = webdriver.ChromeOptions()
    chrome_options.add_argument('--headless')
    chrome_options.add_experimental_option("prefs", {
        "download.default_directory": CSV_TEMP,
        "download.prompt_for_download": False,
        "download.directory_upgrade": True
    })
    print("Files will be saved in:", CSV_TEMP)

    # Launch the browser
    driver = webdriver.Remote(
        command_executor='http://selenium_chrome:4444/wd/hub',
        options=chrome_options
    )
    

    # Set the URL of the webpage
    url = "https://webapps.gsis.gr/dsae2/foreisreg/faces/pages/mainmenu/anOikYpList.xhtml"  # Replace with the actual URL
    driver.get(url)

    button = driver.find_element(By.ID, "anform:xlsxListExportBtn")
    button_text = button.text
    print("Button Text:", button_text)
    button.click()
    time.sleep(5)
    driver.quit()

def transfer():

    source_path = '/shared'
    destination_path = '/shared'

    shutil.copy(source_path,destination_path)




with DAG(
    dag_id='scraping_test',
    default_args=default_args,
    description='A simple scraping DAG',
    start_date= datetime(2023,10,9),
    schedule= '@daily'
) as dag:
    
    scrap_task = PythonOperator(
        task_id = 'scrap_task',
        python_callable = scraping
    )

    transfer_path = PythonOperator(
        task_id = 'transfer_path',
        python_callable= transfer
    )

   
    scrap_task 
