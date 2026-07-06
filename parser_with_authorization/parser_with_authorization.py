import requests

LOGIN_URL = 'http://158.160.172.156/login/'
session = requests.session()


response_html = session.get(LOGIN_URL)
split_str = response_html.text
list_str = split_str.split(' ')
val1 = list_str[list_str.index('name="csrfmiddlewaretoken"') + 1]
val1_final = val1[val1.find('"')+1:]
token = val1_final[:val1_final.find('"')]
data = {
    'username': 'test_parser_user',
    'password': 'testpassword',
}
data.update({'csrfmiddlewaretoken': token})

response = session.post(LOGIN_URL, data=data)
response.encoding = 'utf-8'
print(response.text)
