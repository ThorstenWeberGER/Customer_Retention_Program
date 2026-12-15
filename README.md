![Customer retention program for Travel Tide: a Python scoring model sorts 5782 users into eight segments, each with its own perks. The banner shows the real users per customer group chart from the analysis.](docs/hero-banner.png)

<h1 align="center">Customer Retention Program</h1>

TravelTide has very different target groups: business travelers, the young and budget-oriented, and the rich and wealthy VIPs or premium bookers. So its retention program has to be comprehensive and give every group what it desires most, from discounts to status. [Read more](deliverables/Management_Summary.md)

> **For Recruiters:** A customer segmentation & retention strategy built end-to-end: PostgreSQL data modeling, a Python scoring model, and a C-level presentation translating data into a business decision.

This **real life project** is about customer orientation and using big data to create a better customer experience. It was my mastery project during my studies at Masterschool. It let me combine my years of experience in marketing, research and customer insights with new skills in SQL, Python, storytelling and more. <br><br>Let me know what you think and connect on [Linkedin](https://www.linkedin.com/in/thorweber)

## Who the users are

The analyst report describes the user base. 80% of users are female. The average user is around 43 years old and booked 2.8 trips in 2023. Half are married, and every third has one or more kids. A majority of 80% live spread across the USA, the rest in Canada. NY is the number one hometown, for 11% of users. [Read more](deliverables/Analyst_report.md)

## Project overview

> A data-driven customer retention program for the travel industry. A multi-level scoring model segments the customers, which allows an individual marketing strategy per group, based on better customer understanding.

The objective was to design and implement a personalized rewards program that keeps customers returning to the TravelTide platform. The work had three parts:

- Understand customer behaviour
- Segment the customers
- Design the customer retention program

<details>
<summary>Background information</summary>
<br>The online-booking startup TravelTide is a new player in the online travel industry. It has grown steadily since it was founded, pushed forward by the strength of its data aggregation and search technology.
<br><br>
So far, TravelTide has kept a hyper-focus on building an unfair advantage along a limited number of dimensions. In this case, that means building the biggest travel inventory and making it easily searchable. 
<br><br>
Because of this narrow focus, certain aspects of the TravelTide customer experience are underdeveloped, and customer retention is poor. A newly designed customer retention program is about to change that.
</details>

## Deliverables

- [Management summary](deliverables/Management_Summary.md)
- [Analyst report](deliverables/Analyst_report.md)
- [Presentation (PDF)](deliverables/TT_Customer%20retention%20program_CxO_20250711.pdf)
- [CSV file (user_id, segmentation, perk)](data/tt_users_segment_perks.csv)
- [PostgreSQL script for data model](code/tt_create_data_model.sql)
- [Python Jupyter Notebook](code/TT_scoring_model_final.ipynb)

## Skills built

* Customer segmentation with a multi-level scoring model
* Customized data models built with PostgreSQL
* Data ingestion from PostgreSQL into Python Pandas DataFrames
* Analysis with Pandas and visualization with Matplotlib and Seaborn
* A C-level presentation of the findings, using data storytelling techniques

## My takeaway

A scoring model done manually, in the traditional way, **can lead to biased results**, because you select the distinguishing features yourself. So I am keen on applying **machine learning models** like k-means for the segmentation. This will be my next step in this project, and in becoming a Data Professional.

I loved this project because I could use my broad marketing expertise, and I learned a lot.

## Project organization

<details>
<summary>Data related tasks</summary>

- Create the data model
- Cleansing, transformation, aggregation
- Feature engineering
- Analyse bookings, sessions, user-data
- Build and implement the scoring model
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
- Google Colab, DBeaver, VS Code
- GitHub
- Tableau (t.b.d.)
</details>
