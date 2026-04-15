-- Databricks notebook source
--SELECT first_name,last_name, age, customer_id FROM Customers;
--SELECT DISTINCT(age) FROM customers;
--SELECT COUNT(*) FROM orders;
--SELECT COUNT(DISTINCT age)  FROM customers;
--SELECT * FROM Orders where item = 'Keyboard' OR customer_id = '4';
--SELECT COUNT(*) FROM Orders where amount > 300 and item = 'Keyboard';
--SELECT country, customer_id from customers where first_name = 'Betty';
--SELECT last_name from customers where age = '25' and country = 'UK';
--Select first_name, last_name, age from customers order by age;
--Select * from orders order by customer_id limit 2;
--SELECT * from orders where amount NOT BETWEEN 250 and 600;
--SELECT * from Shippings where status not in ('Pending');
--SELECT count(*) from Orders where item not in ('Keyboard', 'Mousepad')
--SELECT * FROM Customers where first_name like '_av%'
--SELECT * FROM Customers where first_name like 'Jo%' and last_name like 'Re%'
--SELECT count(*) from Orders where item in ('Keyboard') and amount between 300 and 12000;
--Select AVG(amount), MIN(amount) from orders;
--Select ROUND(AVG(amount),2), MIN(amount) from orders;
-----We do use group by statments with aggr functions only --> MIN,MAX,AVG,COUNT,SUM
-----Group by always followed by either FROM or WHERE conditions 
-----Group by must return column name which is used with SELECT
-----Having always always followed by group by 
-----Having must have aggr fun condition used after selection of select column
-----order by always followed by either group by or having
--SELECT customer_id, sum(amount) from Orders group by customer_id order by sum(amount) DESC limit 2;
--SELECT customer_id, sum(amount) from Orders group by customer_id having sum(amount) >= 700;
--SELECT customer_id, sum(amount) FROM payment where staff_id = '2' group by customer_id having sum(amount) > 100
----AS alias keyword can only be used for column name formatting, cant use as with where or having conditions --> it will generate errors
--SELECT first_name as name from customers;
--SELECT order_id, SUM(amount) AS total_spent FROM orders group by order_id having SUM(AMOUNT)>300;
----INNER JOIN table order dont matter in inner join
----If we only write join keywoed, it will behave as inner join by default
--SELECT * FROM orders INNER JOIN customers  on customers.customer_id = orders.customer_id
--SELECT customers.customer_id, first_name, last_name, age, amount FROM customers INNER JOIN orders  on customers.customer_id = orders.customer_id
----FULL OUTER join order of join table dont mtter, it gives all the records from both tables if values not matching will put NULL
--SELECT * FROM orders FULL OUTER JOIN customers  on customers.customer_id = orders.customer_id
--SELECT * FROM orders FULL OUTER JOIN customers  on customers.customer_id = orders.customer_id where customers.customer_id is NULL or  orders.customer_id is NULL 
----LEFT OUtER JOIN/LEFT JOIN (priority is given to left table, returns match from left to right table also if not found values of left table in right --> will give null{will have whole left table}) if anything unique in right table wont give those values
----Order of tables matter
----where orders.customer_id is NULL gives only unique value(NULL value) from left table
--SELECT * FROM customers LEFT OUTER JOIN  orders on customers.customer_id = orders.customer_id;
--SELECT * FROM customers LEFT OUTER JOIN  orders on customers.customer_id = orders.customer_id where orders.customer_id is NULL;
----RIGHT OUTER JOIN/RIGHT JOIN (priority is given to right table, returns match from right to left table also if not found values of right table in left --> will give null{will have whole right table}) if anything unique in left table wont give those values
----Order of tables matter
----where orders.customer_id is NULL gives only unique value(NULL value) from right table
--SELECT * FROM customers RIGHT OUTER JOIN  orders on customers.customer_id = orders.customer_id;
--SELECT * FROM customers RIGHT OUTER JOIN  orders on customers.customer_id = orders.customer_id where customers.customer_id is NULL;
----Union is used to combine result set of two or more select stmts, remember SELECTs to the left and right of UNION do not have the same number of result columns
--SELECT * FROM customers UNION SELECT * FROM orders; 
--SELECT * FROM customers UNION SELECT * FROM orders order by name; 
--Select title, first, last_name from actor inner join film_actor on actor.actor_id = film_actor.film_id INNER JOIN film on film_actor.film_id = film.film_id where first_name = 'Nick' and last_name = 'Walhberg'


--SHOW ALL
--SHOW TIMEZONE
--SELECT NOW()
--SELECT TIMEOFDAY()
--SELECT CURRENT_TIME
--SELECT CURRENT_DATE

--SELECT EXTRACT(YEAR FROM payment_date) FROM payments
--SELECT EXTRACT(YEAR FROM payment_date) AS pay_year FROM payments
--SELECT EXTRACT(MONTH FROM payment_date) AS pay_month FROM payments
--SELECT EXTRACT(QUATER FROM payment_date) AS pay_quater FROM payments
--SELECT AGE(payment_date) from payment
--SELECT TO_CHAR(payment_date, 'MONTH-YYYY') from payment
--SELECT TO_CHAR(payment_date, 'mon/dd/YYYY') from payment
--SELECT TO_CHAR(payment_date, 'dd-MM-YYYY') from payment

--SELECT COUNT(*) FROM payment WHERE (trim(TO_CHAR(payment_date, 'Day'))) = 'Monday'
--OR
--SELECT COUNT(*) FROM payment WHERE EXTRACT(DOW FROM payment_date)= 1;

--SELECT ROUND(rentl_rent/replacement_cost,2)*100 as percent_cost from payment
--SELECT 0.1 * replacemnet_cost as deposit from payment

--SELECT first_name || ' ' || last_name as name from customers;
--SELECT lower(first_name) || '.' || lower(last_name) || '@gmail.com' as email from customers;

--SELECT item, amount from orders where amount > (SELECT avg(amount) from orders )
--SELECT * from orders where item IN (select item from orders where customer_id = '4')
--Select first_name, last_name from customers as C where EXISTS (SELECT * from orders as ord where ord.customer_id = c.customer_id AND amount > 300)
--Select first_name, last_name from customers as C where NOT EXISTS (SELECT * from orders as ord where ord.customer_id = c.customer_id AND amount > 300)

----CASE
SELECT order_id,
CASE when order_id = 1 THEN 'ONE'
	 when order_id = 2 THEN 'ONE'
ELSE 'other'
END
FROM orders;

SELECT order_id,
CASE when (order_id <= 1) THEN 'ONE'
	 when (order_id >= 2) THEN 'TWO'
ELSE 'other'
END
FROM orders;

SELECT
SUM(CASE when (amount between 200 and 350) THEN 1
    ELSE 0
END) AS REGULAR,
SUM(CASE when (amount = 400) THEN 1
ELSE 0
END) AS PLUS,
SUM(CASE when (amount > 400) THEN 1
ELSE 0
END) AS PREMIUM
FROM orders;

--COALESCE
SELECT item, (amount - COALESCE(customer_id,0)) as final from orders;


--SELECT CAST('FIVE' AS INTEGER) AS new_int
--SELECT '5' :: INTEGER
--SELECT CHAR_LENGTH(CAST(amount as VARCHAR)) FROM orders;

INSERT INTO depts(first_name,department)
--NULLIF
SELECT
SUM(CASE when department = 'A' THEN 1 ELSE 0 END)/
NULLIF(SUM(CASE when department = 'B' THEN 1 ELSE 0 END),0) AS department_ratio
FROM depts;
VALUES
('Vinton', 'A'),
('Lauren', 'A'),
('CLAIRE', 'B');

----VIEW
CREATE VIEW cust_order_info AS
SELECT first_name, last_name,age FROM customers INNER JOIN orders on
customers.customer_id = orders.customer_id

SELECT * from cust_order_info;

CREATE OR REPLACE VIEW cust_order_info AS 
SELECT first_name, last_name,age,country FROM customers INNER JOIN orders on
customers.customer_id = orders.customer_id

DROP VIEW IF EXISTS cust_order_info
ALTER VIEW cust_order_info RENAME customer_info;

--RANKS
CREATE TABLE fruits AS
SELECT * FROM (
 VALUES('apple'),('apple'),('orange'),
 ('grapes'),('grapes'),('watermelon')) fruits;
 
 select column1, ROW_NUMBER() OVER(ORDER BY column1) from fruits;
 select column1, RANK() OVER(ORDER BY column1) from fruits;
 select column1, DENSE_RANK() OVER(ORDER BY column1) from fruits;

ROW_NUMBER : Function will just rank all selected rows in an ascending order, regardless of the values that were selected.
RANK(): identical rows are marked with the same rank. Also, please note that if the function skipped a number while ranking (because of row similarity), that rank will be skipped.
DENSE_RANK() : the same rules apply as we described for RANK(), with one difference - when similar rows are detected, the next rank in line isnt skipped.

A Common Table Expression (CTE) in SQL is a one-time result set, i.e. it is a temporary table that exists only during the execution of a single query.

--https://onecompiler.com/mysql/429xjhetb --> more about commands in one line

--https://www.edureka.co/blog/interview-questions/sql-interview-questions --> interview questions

