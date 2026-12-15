![Customer retention program for Travel Tide: a Python scoring model sorts 5782 users into eight segments, each with its own perks. The banner shows the real users per customer group chart from the analysis.](docs/hero-banner.png)

<h1 align="center">Customer Retention Program</h1>

> **For Recruiters:** A customer segmentation & retention strategy built end-to-end: PostgreSQL data modeling, a Python scoring model, and a C-level presentation translating data into a business decision.

This highly interesting **real life project** is all about customer orientation and using big-data for creating a better customer experience. I am very happy about this mastery project during my studies at Masterschool, because it allows me to combine my years of experience in marketing, research and customer insights with new skills in SQL, Python, Storytelling and more. <br><br>Enjoy reading, let me know what you think and connect on [Linkedin](https://www.linkedin.com/in/thorweber)

## Project Overview

> A data-driven customer retention program for the travel industry using segmentation of customers with a multi-level scoring model allowing individual marketing strategies per group based on better customer understanding.

<details>
<summary>Background information</summary>
<br>The online-booking startup TravelTide is a new player in the online travel industry. It has experienced steady growth since it was founded pushed forward by strength of its data aggregation and search technology.
<br><br>
So far, TravelTide has maintained a hyper-focus on building an unfair advantage along a limited number of dimensions - in this case, building the biggest travel inventory and making it easily searchable. 
<br><br>
Because of this narrow focus, certain aspects of the TravelTide customer experience are underdeveloped, resulting in poor customer retention. A newly designed customer retention program is about to change that.
</details>

## Objectives
> Design and imlement a personalized rewards program that keeps customers returning to the TravelTide platform.

- Understand customers behaviour
- Customer segmentation
- Design customer retention program

## Management Summary

We have very different target groups. From business travelers, the young budget oriented and the rich and wealthy VIPs or premium bookers. Accordingly we need a comprehensive program giving every group what it desires most. From discounts to status. [Read more](deliverables/Management_Summary.md)

## Analyst Report

Our user base is female (80%) around 43 years old and booked 2.5 trips in 2023. Half is married, every third has one or more kids. Majority of 80% live spread across USA (rest in Canada) with NY being number one hometown for 11% of our users.  [Read more](deliverables/Analyst_report.md)

## Deliverables

- [Management summary](deliverables/Management_Summary.md)
- [Analyst report](deliverables/Analyst_report.md)
- [Presentation (PDF)](deliverables/TT_Customer%20retention%20program_CxO_20250711.pdf)
- [CSV file (user_id, segmentation, perk)](data/tt_users_segment_perks.csv)
- [PostgreSQL script for data model](code/tt_create_data_model.sql)
- [Python Jupyter Notebook](code/TT_scoring_model_final.ipynb)

## Skills built

* Customer Segmentation with a multi-level scoring model 
* Built customized data models with PostgreSQL
* Ingest data from PostgreSQL into Python Pandas DataFrames
* Analysis with Pandas and visualization with Matplotlib and Seaborn
* Engaging C-level presentation of findings using Data Storytelling techniques

## My Takeaway

I loved this project as I could make use of my broad marketing expertise. And I learned a lot. But doing a scoring model manually in the traditional way **can lead to biased results** as one selects the distinguishing features yourself. 

Therefore I am keen on  applying **machine learning models** like k-means for the segmentation. This will be my next step in this project and becoming a Data Professional. 
 
## Project Organization

<details>
<summary>Data related tasks</summary>

- Create the data model
- Cleansing, transformation, aggregation
- Feature engineering
- Analyse bookings, sessions, user-data
- Built and implement scoring model
</details>

<details>
<summary>Github directory structure</summary>

&nbsp;&nbsp;&nbsp;&nbsp;main<br>
&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;/code<br>
&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;/collaterals<br>
&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;/data<br>
&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;/deliverables
</details>
<details>
<summary>Tech stack</summary>

- PostgreSQL (Joins, Aggregation, Grouping, Window Functions)
- Python (Numpy, Pandas, SciKitLearn, Seaborn, Matplotlib)
- Google Colab, DBeawer, VS Code
- GitHub
- Tableau (t.b.d.)
</details>
