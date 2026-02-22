"""
    UNSW 2025 T1, COMP9331 Assignment, A simple command line forum, Server.
    @author: z5596858, Jin Liu, 2025.04.06
    @version: v1.6, 2025.04.18
"""
from socket import *
import sys
from threading import Thread, Event
import json
from random import random
import select
import os
import re


class Server:
    def __init__(self):
        self.COMMANDS = {'LOGIN_USER', 'LOGIN_PWD', 'CREATE_ACCOUNT', 'CRT', 'MSG', 'DLT', 'EDT', 'LST', 'RDT', 'UPD', 'DWN', 'RMV', 'XIT'}
        self.REQUEST_KEYS = {'cmd', 'msg', 'args', 'from', 'check_code', 'seq_no'}
        self.BLOCK_TIME = 0.1                           # udp server blocking time
        self.udp_server_running = True                  # set False to stop the server
        self.tcp_server_running = True
        self.tcp_server_socket = None
        self.file_events = {}                           # {'event':{'success': Event(), 'failure': Event()}}, used for file uploading & downloading
        self.client = None                              # current udp client address: (ip, port)
        self.request = {}                               # current client request
        self.response = {}                              # response buffer (used for retransmission) {client: buffer}
        self.clients = {}                               # online udp clients status dict {(address, port) : {'user': 'name', 'uploading': false}}
        self.online_users = set()                       # username
        self.threads = []                               # current active threads
        self.thread_attachments = {}                    # {'thread': [file1, file2, ...], 'thread2': [file1,...]...}
        self.thread_author = {}                         # {'thread_title1': 'author'}, authors of current active threads
        self.thread_msg_cnt = {}

    def start(self):
        self.setup_socket()
        self.launch_udp_server()

    def stop_udp(self):
        self.udp_server_running = False
        self.udp_server_socket.close()

    def stop_tcp(self):
        self.tcp_server_running = False
        self.tcp_server_socket.close()

    # check if the port is occupied, need server_address to check!
    def _check_port(self, protocol_type: str = 'UDP'):
        if protocol_type == 'UDP':
            with socket(AF_INET, SOCK_DGRAM) as s:
                try:
                    s.bind(self.server_address)
                except error:
                    print(f"[!] ==== Error. UDP server port {self.server_port} is occupied. ====")
                    sys.exit()
            return
        # else check TCP port
        with socket(AF_INET, SOCK_STREAM) as s:
            try:
                s.bind(self.server_address)
            except error:
                print(f"[!] ==== Error. TCP server port {self.server_port} is occupied. ====")
                sys.exit()

    # get server address from command line
    def _get_server_port(self):
        if len(sys.argv) != 2:
            print("[!] ==== Error usage, python server.py server_port ====")
            sys.exit()
        try:
            server_port = int(sys.argv[1])
            if not 1024 <= server_port <= 65535:
                raise ValueError
        except ValueError:
            print("[!]==== Error, server port must be in [1024, 65535]. ====")
            sys.exit()
        return server_port

    # check command line arguments (2 or 3 is acceptable)
    def setup_socket(self):
        self.server_host = 'localhost'
        self.server_port = self._get_server_port()
        self.server_address = (self.server_host, self.server_port)
        self._check_port()                                            # need server_address to check!
        self.udp_server_socket = socket(AF_INET, SOCK_DGRAM)

    def launch_udp_server(self):
        self.udp_server_socket.bind(self.server_address)
        print('Waiting for clients')
        while self.udp_server_running:
            if self.receive_udp():                                          # udp request data received
                if testing:
                    if random() < 0.5:                                          # simulate packet loss
                        print(f"[*] UDP packet (seq# {self.request['seq_no']}) loss, no response")
                        continue
                if not self.check_request_udp_format(self.request):          # request message & command format check
                    print('[!] Bad request message format')
                    continue
                if self.request['cmd'] in ('LOGIN_USER', 'LOGIN_PWD', 'CREATE_ACCOUNT'):
                    self.process_login()                                    # username check passed or not passed
                    continue
                self.process_udp_requests()
            else:
                self.file_transfer_listen()

    # set all current online clients' status
    # client: (addr, port), attr_dict: {attribute: value}
    # e.g., attr: uploading -> bool       client is uploading file
    # e.g., attr: downloading -> bool     client is downloading file
    def set_clients(self, client: tuple, attr: dict):
        # !!! if client exists in clients, add some new key:value
        if client in self.clients:
            for key in attr:
                self.clients[client][key] = attr[key]
        else:
            client_states = {}
            for key in attr:
                client_states[key] = attr[key]
            self.clients[client] = client_states
        # print(f'[Testing...] self.clients[client]: {self.clients[client] }')


    def file_transfer_listen(self):
        # check if some file uploading ended
        for client in self.file_events:
            # two states must be processed together in our program!, so judge on state in dict suffice
            if not 'uploading' in self.clients[client] or not 'downloading' in self.clients[client]:
                # print('[!] not uploading or downloading')
                return
            upload, download = self.clients[client]['uploading'], self.clients[client]['downloading']
            if not (upload or download):
                # print('[!] not upload or download. up: {upload}, down: {download}.')
                continue
            success, failure = self.file_events[client]['success'].is_set(), self.file_events[client]['failure'].is_set()
            if not (success or failure):
                # print('[!] not success or failure. success: {success}, failure: {failure}.')
                continue

            request = self.clients[client]
            user, file_name, thread_title = request["from"], request["args"][1], request["args"][0]
            if upload:
                if success:
                    print(f'{user} uploaded file "{file_name}" to "{thread_title}" thread')
                    self._update_thread(client)                               # write 'upload file' info on the thread
                    self.thread_attachments[thread_title].append(file_name)  # add file_name to thread's attachment list
                else: # failure
                    print(f'[!] {user} upload file {file_name} failed!')
            else:   # download
                if success:
                    print(f'"{file_name}" downloaded from Thread "{thread_title}"')
                else: # failure
                    print(f'[!] {user} download file {file_name} failed!')
            self._clear_file_transfer_state(client)


    def _clear_file_transfer_state(self, client: tuple):
        self.file_events[client]['success'].clear()
        self.file_events[client]['failure'].clear()
        self.set_clients(client, {'uploading': False})
        self.set_clients(client, {'downloading': False})


    # update upload information for thread
    def _update_thread(self, client):
        # print(f'[Testing...] self.clients[{client}]: {self.clients[client]}')
        thread_title, file_name = self.clients[client]['args']
        user = self.clients[client]['from']
        # real_file = thread_title + '-' + file_name
        try:
            with open(thread_title, 'a') as f:
                f.write(f'\n{user} uploaded {file_name}')
        except FileNotFoundError:
            print(f'[*] File "{thread_title}" not found, update thread "{thread_title}" failed')
        except Exception as e:
            print(f'[*] update thread, Unknown error: {e}')


    # def send_udp(self, status: int, message: str = '', ack_no = 0):
    def send_udp(self, status: int, msg: str = ''):
        response = {
            'status': status,                       # status code
            'msg': msg,                             # response message
            'ack_no': self.request['seq_no'],       # ack no
        }
        self.response[self.client] = response
        self.udp_server_socket.sendto(json.dumps(response).encode(), self.client)


    def receive_udp(self):
        try:
            readable, _, _ = select.select([self.udp_server_socket], [], [], self.BLOCK_TIME)
            if readable:
                message, client_address = self.udp_server_socket.recvfrom(1024)
                request = json.loads(message.decode())                          # user request message
                # receive duplicated segment, just send response
                if (client_address in self.clients and
                        request['seq_no'] == self.clients[client_address]['seq_no']):
                    self.udp_server_socket.sendto(json.dumps(self.response[client_address]).encode(), self.client)
                    return False
                self.request = request                                          # current client request
                self.client = client_address                                    # current client address (ip, port)
                self.set_clients(self.client, request)                          # set states of all online clients
                # print(f"""[*] Received "{request['cmd']}" (seq# {request['seq_no']}) from {client_address}""")
                return True
        except KeyboardInterrupt:
            print('[!] Server stopped.')
            self.udp_server_socket.close()
            sys.exit()
        except ConnectionResetError:
            print('[!] Client disconnected.')
        return False


    def check_request_udp_format(self, request: dict):
        try:  # wrong message format
            for key in request:
                if not key in self.REQUEST_KEYS:
                    self.send_udp(100)
                    return False
        except:
            self.send_udp(100)
            return False
        if not request['cmd'] in self.COMMANDS:             # command format check should be on client side
            return False
        return True


    def _process_login_username(self):
        req = self.request
        print('Client authenticating')
        if not os.path.exists('credentials.txt'):
            open('credentials.txt', 'w').close()
        try:
            with open('credentials.txt', 'r') as file:
                for line in file:
                    line = line.strip()
                    if not line:    continue                # skip empty line
                    if line.count(' ') != 1:                # allow one space only
                        print(f'[!] "credential.txt" line format incorrect: {line}!')
                        return
                    username = line.split()[0]
                    if req['from'] == username:
                        self.send_udp(200)              # 200 LOGIN_USER. OK, username check passed (and have not logged in)
                        # print(f'''[*] username: "{req['from']}" is found!''')
                        return
        except Exception as e:
            print(f'[!] File "credentials.txt" error!: {e}')
            return
        self.send_udp(300)                          # 300 LOGIN_USER, username not found, create new user on client side
        # print(f'''[*] username: "{req['from']}" is not found!''')


    def _process_login_pwd(self):
        req = self.request
        with open('credentials.txt', 'r') as file:
            for line in file:
                line = line.strip()
                if not line:    continue                # skip empty line
                if line.count(' ') != 1:                # allow one space only
                    print(f'[!] "credential.txt" line format incorrect: {line}!')
                username, pwd = line.split()
                if req['from'] == username and req['msg'] == pwd:
                    self.send_udp(201)              # 201 LOGIN_PWD. OK, password check passed
                    # print(f'''[*] User "{req['from']}" successfully logged in!''')
                    print(f"""{req['from']} successful login""")
                    return True
        # print(f'''[*] User "{req['from']}" login failed, invalid password!''')
        print('Incorrect password')
        self.send_udp(301)                          # 301 LOGIN_PWD, password incorrect
        return False


    def _process_create_account(self):
        req = self.request
        # print('New user')
        print('New user')
        try:
            with open('credentials.txt', 'a') as file:
                file.write(req['from'] + ' ' + req['msg'] + '\n')
            self.send_udp(202)                      # 202 CREATE_ACCOUNT. OK, create account successfully
            # print(f'''[*] User "{req['from']}" successfully created and logged in!''')
            print(f'{req["from"]} successfully logged in')
            return True
        except:
            print(f'[*] Write file "credentials.txt" error!')
            print(f'''[*] Create username "{req['from']}" failed!''')
            self.send_udp(302)                      # 302 CREATE_ACCOUNT. Error, create account failed
            return False


    # handle login & create new account request
    def process_login(self):
        request = self.request
        user = request['from']
        cmd = request['cmd']
        # if user has already logged in
        if user in self.online_users:
            # already logged in by another client, may be: LOGIN_USER, LOGIN_PWD, CREATE_ACCOUNT (before you enter username, pwd or new account pwd)
            print(f"{user} has already logged in")
            self.send_udp(103)                      # 103 LOGIN_USER. username has already logged in by another Client
            return
        # or not, check username
        login_success = False
        # if not os.exist()
        if cmd == 'LOGIN_USER':
            self._process_login_username()
        elif cmd == 'LOGIN_PWD':
            login_success = self._process_login_pwd()
        else: # cmd == 'CREATE_ACCOUNT':
            login_success = self._process_create_account()
        if login_success:
            self.online_users.add(user)              # add current user to server online user list
            if testing:
                print(f"[*] Current online users: {', '.join(self.online_users)}")


    # process all other UDP requests
    def process_udp_requests(self):
        cmd = self.request['cmd']
        user = self.request['from']
        print(f'{user} issued {cmd} command')
        getattr(self, f'process_{cmd.lower()}')()           # e.g., call self.process_xit()


    def process_xit(self):
        user = self.request['from']
        self.send_udp(203)                      # user exit confirmed
        if user in self.online_users:
            self.online_users.remove(user)
        self.clients[self.client].clear()
        self.response[self.client].clear()
        print(f"{user} exited")
        if not self.online_users:
            print('\nWaiting for clients')
        if testing:
            print(f"[*] Current online users: {', '.join(self.online_users)}")


    # list thread
    def process_lst(self):
        threads = self.threads                  # get all active threads
        if threads:
            self.send_udp(204, msg ='\n'.join(threads))
        else:
            self.send_udp(304)


    # create thread
    def process_crt(self):
        user = self.request['from']
        args = self.request['args']
        thread_title = args[0]
        if thread_title in self.threads:
            self.send_udp(305)
            print(f'Thread "{thread_title}" exists')
        else:
            try:
                with open(thread_title, 'w') as file:
                    file.write(f"{user}")
            except:
                print('[!] Write thread file "{thread_title}" error!')
                self.send_udp(105)
            else:
                self.threads.append(thread_title)
                self.thread_attachments[thread_title] = []  # initiate the attachment list for the thread
                self.thread_author[thread_title] = user
                self.thread_msg_cnt[thread_title] = 0
                self.send_udp(205)
                print(f"""Thread "{thread_title}" created""")


    def process_rdt(self):
        # user = self.request['from']
        args = self.request['args']
        thread_title = args[0]
        if not thread_title in self.threads:
            self.send_udp(306)                  #  RDT. Read failed, Thread xxx does not exist
            print(f"Incorrect thread specified")
        else:
            try:
                with open(thread_title, 'r') as file:
                    lines = file.readlines()
            except:
                print('[*] Read thread file "{thread_title}" error!')
                self.send_udp(106)              # RDT. read thread file error
            else:
                lines.pop(0)
                self.send_udp(206, msg =''.join(lines))
                print(f"""Thread "{thread_title}" read""")


    # remove thread and related file, related attached files, related active thread list
    def _remove_thread(self, thread_title: str):
        try:
            os.remove(thread_title)
            for file in self.thread_attachments[thread_title]:
                file_name = thread_title + '-' + file
                os.remove(file_name)
        except Exception as e:
            print(f"[!] Failed to remove thread file or attachments: {e}")
            return False
        else:
            self.threads.remove(thread_title)               # remove thread from active thread list
            self.thread_author.pop(thread_title)            # remove {thread: author} item
            self.thread_attachments.pop(thread_title)       # remove {thread: [attachments_list]} item
            self.thread_msg_cnt.pop(thread_title)         # remove {thread: msg_lines} item
            return True


    # remove thread
    def process_rmv(self):
        user = self.request['from']
        args = self.request['args']
        thread_title = args[0]
        # thread doesn't exist
        if not thread_title in self.threads:
            self.send_udp(307, msg = "The thread doesn't exist")
            print(f"Thread '{thread_title}' cannot be removed (doesn't exist)")
            return
        # thread not created by the user
        if user != self.thread_author[thread_title]:
            self.send_udp(307, msg = 'The thread was created by another user and cannot be removed')
            print(f'Thread "{thread_title}" cannot be removed! (created by another user)')
            return
        # thread file does not exist
        if not os.path.exists(thread_title):
            self.send_udp(307, msg = "[!] Remove thread file error (file does not exist)")
            print(f'Thread file "{thread_title}" does not exist!')
            return

        # remove thread
        if self._remove_thread(thread_title):
            print(f'Thread "{thread_title}" removed')
            self.send_udp(207)
        else:
            self.send_udp(307, msg = "[!] Remove thread file and attachments error")
            print('[!] RMV. Remove thread file "{thread_title}" and attachments error!')


    def process_msg(self):
        user = self.request['from']
        args = self.request['args']
        thread_title, msg = args[0], args[1]
        # msg_cnt = self.thread_msg_cnt[thread_title]

        if not thread_title in self.threads:
            self.send_udp(308)                                      #  MSG. Post message error (thread doesn't exist)
            print(f"Failed to post message (incorrect thread '{thread_title}' specified)")
        else:
            try:
                with open(thread_title, 'a') as file:
                    file.write(f"\n{self.thread_msg_cnt[thread_title] + 1} {user}: {msg}")
            except:
                print(f'[*] MSG. Write/Read thread file "{thread_title}" error!')
                self.send_udp(108)                                  # MSG. Write/Read thread file error!
            else:
                # print(f"'{user}' posted to '{thread_title}' thread")
                print(f'Message posted to "{thread_title}" thread')
                self.thread_msg_cnt[thread_title] += 1              # message count += 1
                self.send_udp(208)                                  # MSG. Post message successfully


    # process file upload
    def process_upd(self):
        # user = self.request['from']
        args = self.request['args']
        thread_title, file_name = args[0], args[1]
        file_to_save = thread_title + '-' + file_name                            # real file name on disk
        # thread doesn't exist
        if not thread_title in self.threads:
            self.send_udp(309, msg ="Upload file error (thread doesn't exist)")  #  UPD. Upload file error (thread doesn't exist)
            print(f"Failed to upload (incorrect thread '{thread_title}' specified)")
            return
        # file already exists
        if file_name in self.thread_attachments[thread_title]:
            self.send_udp(309, msg = "Upload file error (file already exists)")  #  UPD. Upload file error (file exists for the thread)
            print(f"Failed to upload (file '{file_name}' already exists for thread '{thread_title}')")
            return
        # start uploading file
        # self.threads_attachments[thread_title].append(file_name)        # add file to thread's attachment list
        event = {'success': Event(), 'failure': Event()}                 # events attached to each UDP client for file uploading and downloading
        self.file_events[self.client] = event
        self.set_clients(self.client, {'uploading': True})           # set client uploading status, used for transfer complete detection
        self.set_clients(self.client, {'downloading': False})        # ! set client downloading status, used for transfer complete detection
        self.send_udp(209)                                               # UPD. Upload file started
        if not hasattr(self, 'tcp_server_thread') or not self.tcp_server_thread.is_alive():
            tcp_args = ('UPD', self.server_address, self.client, self.file_events, file_to_save)
            self.tcp_server_thread = TCPServerThread(*tcp_args)
            self.tcp_server_thread.start()


    # process file download
    def process_dwn(self):
        # user = self.request['from']
        args = self.request['args']
        thread_title, file_name = args[0], args[1]
        file_to_read = thread_title + '-' + file_name                                      # real file name on disk

        # Thread doesn't exist
        if not thread_title in self.threads:
            self.send_udp(310, msg = "Download file error (thread doesn't exist)")
            print(f'Incorrect thread specified')
            return
        # file does not exist in Thread
        if not file_name in self.thread_attachments[thread_title]:
            self.send_udp(310, msg = f'File does not exist in Thread "{thread_title}"')
            print(f'"{file_name}" does not exist in Thread "{thread_title}"')
            return
        # check if the file on disk is available
        if not Server.file_download_check(file_to_read):
            self.send_udp(310, msg = "[!] File download error (file does not exist or cannot be accessed)")
            return


        # start downloading file
        event = {'success': Event(), 'failure': Event()}                 # events attached to each UDP client for file uploading and downloading
        self.file_events[self.client] = event
        self.set_clients(self.client, {'downloading': True})         # set client uploading status, used for transfer complete detection
        self.set_clients(self.client, {'uploading': False})          # ! set client uploading status, used for transfer complete detection
        self.send_udp(210)                                               # DWN. Download file started
        if not hasattr(self, 'tcp_server_thread') or not self.tcp_server_thread.is_alive():
            tcp_args = ('DWN', self.server_address, self.client, self.file_events, file_to_read)
            self.tcp_server_thread = TCPServerThread(*tcp_args)
            self.tcp_server_thread.start()


    # check if the file on disk is available
    @staticmethod
    def file_download_check(file_name: str):
        if not os.path.exists(file_name):
            print(f"[!] Error: File '{file_name}' does not exist")
            return False
        try:
            with open(file_name, 'rb'):
                pass
            return True
        except Exception as e:
            print(f"[!] Error accessing '{file_name}': {e}")
            return False


    # edit message
    def process_edt(self):
        args, msg, user = self.request['args'], self.request['msg'], self.request['from']
        thread_title, msg_num = args[0], args[1]

        # Thread doesn't exist
        if not thread_title in self.threads:
            self.send_udp(312, msg = f"Thread '{thread_title}' does not exist")
            print(f'Message cannot be edited')
            return

        # Thread file doesn't exist
        if not os.path.exists(thread_title):
            self.send_udp(312, msg = "[!] Error: Thread file does not exist")
            print(f"[!] Error: Thread file does not exist")
            return False

        # file accessing to edit message
        msg_num_exists = False
        is_owner = False
        special = r"""~!@#$%^&*_-+=`|\(){}[]:;"'<>,.?/"""
        user_pattern = rf'[A-Za-z0-9{re.escape(special)}]+'
        try:
            with open(thread_title, 'r') as f:
                lines = []
                for line in f:
                    m = re.match(rf'^(\d+)\s({user_pattern}):\s', line)
                    if m and msg_num == m.group(1):             # found the msg with msg_num
                        msg_num_exists = True
                        if user == m.group(2):                  # user is the owner of the message
                            is_owner = True
                            end = '\n' if line[-1] == '\n' else ''  # if no '\n' at the end of file, remain the same
                            line = f"{msg_num} {user}: {msg}{end}"
                    lines.append(line)
            with open(thread_title, 'w') as f:
                f.writelines(lines)
        except Exception as e:
            self.send_udp(312, msg = "[!] Error accessing thread file")
            print(f"[!] EDT. Error accessing '{thread_title}': {e}")
        else:
            if not msg_num_exists:
                self.send_udp(312, msg="The message does not exist")
                print(f'Message cannot be edited (message does not exist)')
            elif not is_owner:
                self.send_udp(312, msg="The message belongs to another user and cannot be edited")
                print(f'Message cannot be edited (message belongs to another user)')
            else:
                self.send_udp(212)                          # The message has been edited
                print(f'Message has been edited')


    def process_dlt(self):
        args, user = self.request['args'], self.request['from']
        thread_title, msg_num = args[0], args[1]

        # Thread doesn't exist
        if not thread_title in self.threads:
            self.send_udp(313, msg=f"Thread '{thread_title}' does not exist")
            print(f'Message cannot be deleted')
            return

        # Thread file doesn't exist
        if not os.path.exists(thread_title):
            self.send_udp(313, msg="[!] Error: Thread file does not exist")
            print(f"[!] Error: Thread file does not exist")
            return False

        # file accessing to delete message
        msg_num_exists = False
        is_owner = False
        edit_msg_num = False
        special = r"""~!@#$%^&*_-+=`|\(){}[]:;"'<>,.?/"""
        user_pattern = rf'[A-Za-z0-9{re.escape(special)}]+'
        try:
            with open(thread_title, 'r') as f:
                lines = []
                for line in f:
                    if edit_msg_num:
                        line = re.sub(r'^(\d+)', lambda m2: f'{int(m2.group(1)) - 1}', line)
                        lines.append(line)
                        continue
                    m = re.match(rf'^(\d+)\s({user_pattern}):\s', line)
                    if m and msg_num == m.group(1):  # found the msg with msg_num
                        msg_num_exists = True
                        if user == m.group(2):  # user is the owner of the message
                            is_owner, edit_msg_num = True, True
                            continue
                    lines.append(line)
            if lines: lines[-1] = lines[-1].strip('\n')             # remove the '\n' of last line
            with open(thread_title, 'w') as f:
                f.writelines(lines)
                print(f'lines: {lines}')
        except Exception as e:
            self.send_udp(313, msg="[!] Error accessing thread file")
            print(f"[!] EDT. Error accessing '{thread_title}': {e}")
        else:
            if not msg_num_exists:
                self.send_udp(313, msg="The message does not exist")
                print(f'Message cannot be deleted (message does not exist)')
            elif not is_owner:
                self.send_udp(313, msg="The message belongs to another user and cannot be deleted")
                print(f'Message cannot be deleted (message belongs to another user)')
            else:
                self.send_udp(213)  # The message has been edited
                self.thread_msg_cnt[thread_title] -= 1
                print(f'Message has been deleted')



class TCPServerThread(Thread):
    def __init__(self, command, server_address, udp_client_address, file_events, file_name):
        super().__init__()
        self.command = command
        self.server_address = server_address
        self.udp_client_address = udp_client_address
        self.file_events = file_events
        self.file_name = file_name
        self.tcp_server_socket = None
        self.tcp_server_running = True
        self.tcp_events = {}                    # if all tcp connection socket end, end this listening tcp socket


    def run(self):
        self.file_events[self.udp_client_address]['success'].clear()
        self.file_events[self.udp_client_address]['failure'].clear()
        try:
            self.tcp_server_socket = socket(AF_INET, SOCK_STREAM)
            self.tcp_server_socket.bind(self.server_address)
            self.tcp_server_socket.listen(5)            # 5 TCP handshake clients in queue at most
            self.tcp_server_socket.settimeout(2)        # timeout of accept
            if testing:
                print(f"[*] TCP start, listening on {self.server_address}")
            while self.tcp_server_running:
                client_socket, client_address = self.tcp_server_socket.accept()
                self.tcp_events[client_address] = Event()                   # one event for every connection
                if testing:
                    print(f"[*] New TCP connection from {client_address}")
                client_thread = Thread(
                    target = self.connection_thread,
                    args = (client_socket, client_address)
                )
                client_thread.start()
                client_thread.join()
        except timeout:
            pass                        # just go to finally and stop socket
        except KeyboardInterrupt:
            print("[!] TCP server shutdown by keyboard interrupt")
        except Exception as e:
            print(f"[!] Unexpected TCP server error: {e}")
        finally:
            self.stop_listen_tcp()


    # tcp connection thread
    def connection_thread(self, *args):
        client_sock, client_addr = args
        try:
            if self.command == 'UPD':
                self._upload_file(client_sock)
            else:   # DWN
                self._download_file(client_sock)
            self.file_events[self.udp_client_address]['success'].set()
        except Exception as e:
            print(f"[!] Client {client_addr} error: {e}")
            self.file_events[self.udp_client_address]['failure'].set()
        finally:
            self.stop_connect_tcp(client_sock, client_addr)


    def _upload_file(self, client_sock):
        with open(self.file_name, 'wb') as f:
            while True:
                data = client_sock.recv(1024)
                if not data: break
                f.write(data)


    def _download_file(self, client_sock):
        with open(self.file_name, 'rb') as f:
            while True:
                data = f.read(1024)
                if not data: break
                client_sock.send(data)


    def stop_connect_tcp(self, sock, addr):
        if testing:
            print(f"[*] {addr} connection closed")
        sock.close()
        self.tcp_events[addr].set()                         # notify listen tcp


    def stop_listen_tcp(self):
        self.tcp_server_running = False
        if self.tcp_server_socket:
            try:
                self.tcp_server_socket.close()
                if testing:
                    print("[*] TCP server socket closed")
            except Exception as e:
                print(f"[!] Error closing socket: {e}")


def main():
    server = Server()
    server.start()


if __name__ == '__main__':
    testing = False             # set it to True to print some useful information for testing purpose
    main()