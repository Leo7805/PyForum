"""
    UNSW 2025 T1, COMP9331 Assignment, A simple command line forum, Client.
    @author: z5596858, Jin Liu, 2025.04.06
    @version: v1.7, 2025.04.18
"""
from socket import *
import json
from threading import Thread, Event
import random
import time
import sys
import re
from enum import Enum, auto
import os



class Client:
    class UserStatus(Enum):                 # user login status
        VALID = auto()
        NOT_FOUND = auto()
        ALREADY_LOGGED_IN = auto()


    def __init__(self):
        self.COMMANDS = {'CRT', 'MSG', 'DLT', 'EDT', 'LST', 'RDT', 'UPD', 'DWN', 'RMV', 'XIT'}
        self.server_port = None
        self.server_host = None                 # ip
        self.server_address = None              # (ip, port)
        self.client_socket = None
        self.password = None
        self.username = None
        self.udp_buffer = {}                    # buffer UDP for retransmitting purpose
        self.udp_response = {}                  # store the received UDP response segment
        self.client_running = True
        self.SOCK_TIMEOUT = 0.6                 # socket timeout time, i.e., packet timeout, then retransmit
        random.seed(time.time())
        self.seq_no = random.randrange(1000000) # udp segment sequence no.
        self.upload_success = Event()           # event used by TCP thread to notify UDP main thread the upload success
        self.upload_failure = Event()
        self.download_success = Event()         # event used by TCP thread to notify UDP main thread the upload success
        self.download_failure = Event()
        self._uploading = True                  # if file is uploading now
        self._downloading = True                # if file is downloading now


    def start(self):
        self.setup_socket(self.SOCK_TIMEOUT)
        self.login()
        self.user_interact()


    def stop(self):
        self.client_running = False
        self.client_socket.close()


    # get server address from command line
    @staticmethod
    def _get_server_port():
        if len(sys.argv) != 2:
            print("[!]==== Error usage, python client.py server_port ====")
            sys.exit()
        try:
            server_port = int(sys.argv[1])
            if not 1024 <= server_port <= 65535:
                raise ValueError
        except ValueError:
            print("[!]==== Error usage, 1024 <= server_port <=65535 ====")
            sys.exit()
        return server_port


    def setup_socket(self, socket_timeout = 0.5):
        self.server_host = 'localhost'
        self.server_port = Client._get_server_port()
        self.server_address = (self.server_host, self.server_port)
        self.client_socket = socket(AF_INET, SOCK_DGRAM)
        self.client_socket.settimeout(socket_timeout)


    # name identifier checking prompt
    @staticmethod
    def _improper_naming_prompt(name: str):
        print(f"\n==== Improper naming of {name} ====")
        print("Allowed characters:")
        print('\t1. uppercase characters (A-Z)), lowercase characters (a-z)')
        print('\t2. digits (0-9))')
        print('\t' + r"""3. special characters (!@#$%^&*_-+=`|\(){}[]:;"'<>,.?/)""" + '\n')


    # check if identifier is valid
    @staticmethod
    def _check_identifier(identifier: str) -> bool:
        special = r"""~!@#$%^&*_-+=`|\(){}[]:;"'<>,.?/"""
        pattern = rf'^[A-Za-z0-9{re.escape(special)}]+$'
        return re.match(pattern, identifier) is not None


    # verify username from remote server
    def _verify_username(self):
        self.send_udp('LOGIN_USER')  # send username to remote server
        response = self.receive_udp()
        if response['status'] == 200:  # 200 LOGIN_USER. OK, username check passed (and have not logged in)
            # print(f"[*] username '{self.username}' is verified from remote server!'")
            return Client.UserStatus.VALID
        elif response['status'] == 300:  # 300 LOGIN_USER, username not found, create new user on client side
            # print(f"[*] username '{self.username}' is NOT found from remote server!")
            return Client.UserStatus.NOT_FOUND
        else:  # 103, LOGIN_USER. username has already logged in by another Client
            print(f"{self.username} has already logged in")
            return Client.UserStatus.ALREADY_LOGGED_IN


    # check naming format of username
    def _check_username(self):
        try:
            while True:
                username = input('Enter username: ')
                if Client._check_identifier(username):
                    self.username = username
                    break
                Client._improper_naming_prompt('username')
        except KeyboardInterrupt:
            print('[!] Client stopped')
            self.stop()
            sys.exit()
        return self._verify_username()


    # verify pwd from remote server
    def _verify_pwd(self):
        self.send_udp('LOGIN_PWD', self.password)  # send username & password to remote server
        response = self.receive_udp()
        if response['status'] == 201:  # password check passed
            # print(f"[*] password '{self.password}' is verified from remote server!'")
            return True
        else:  # 301, password incorrect
            print('Invalid password')
            return False


    def _check_pwd(self):
        # a. check naming format of password
        try:
            while True:
                password = input('Enter password: ')
                if Client._check_identifier(password):
                    self.password = password
                    break
                Client._improper_naming_prompt('password')
        except KeyboardInterrupt:
            print('[!] Client stopped')
            self.stop()
            sys.exit()
        return self._verify_pwd()


    # client create an account from remote server
    def _create_account(self):
        # a. check naming format of password (username has already checked)
        try:
            while True:
                password = input('New user, enter password: ')
                if Client._check_identifier(password):
                    self.password = password
                    break
                Client._improper_naming_prompt('password')
        except KeyboardInterrupt:
            print('[!] Client stopped')
            self.stop()
            sys.exit()
        # b. save new pwd
        self.send_udp('CREATE_ACCOUNT', self.password)
        response = self.receive_udp()
        if response['status'] == 202:  # CREATE_ACCOUNT. OK, create account successfully
            if testing:
                print('[*] Account created')
            return True
        else:  # 302
            print('[!] Create account failed!')
            return False


    def login(self):
        while True:
            status = self._check_username()
            if status == Client.UserStatus.ALREADY_LOGGED_IN:  # username has already logged in (by other client)
                continue
            if status == Client.UserStatus.VALID:  # username checked pass (and haven't logged in)
                if not self._check_pwd():  # pwd check failed, enter username again
                    continue
            elif not self._create_account():  # create new account
                continue
            print('Welcome to the forum')
            break

    # send udp segment to server
    def send_udp(self, command: str, message: str = '', args=None) -> None:
        request = {
            'cmd': command,         # user command
            'msg': message,         # extra message
            'args': args,           # command arguments
            'from': self.username,  # login account
            'seq_no': self.seq_no,  # sequence number
        }
        # unblocked client socket send_to
        self.udp_buffer = request
        udp_bytes = json.dumps(request).encode()
        # print(f"[*] Sending UDP segment: '{command}' (seq# {self.seq_no})")
        try:
            self.client_socket.sendto(udp_bytes, self.server_address)
        except socket.timeout:
            print(f"[*] Sending UDP segment: '{command}' (seq# {self.seq_no}) failed, send buffer is full!")
        self.seq_no += len(udp_bytes)


    # retransmit udp segment if timeout
    def retransmit_udp(self):
        # print(f'self.udp_buffer: {self.udp_buffer}')
        seg = self.udp_buffer
        if testing:
            print(f"[*] Retransmitting UDP segment: '{seg['cmd']}' (seq# {seg['seq_no']})")
        # print(f"[*] Retransmitting UDP segment (seq # {seg['seq_no']})")
        try:
            udp_bytes = json.dumps(seg).encode()
            self.client_socket.sendto(udp_bytes, self.server_address)
        except socket.timeout:
            print(f"[*] Retransmitting UDP segment (seq# {seg['seq_no']}) failed, send buffer is full!")


    # receive udp segment from server
    def receive_udp(self) -> dict:
        while True:
            try:
                response_bytes, server_addr = self.client_socket.recvfrom(1024)
                response = json.loads(response_bytes.decode())  # dict
            except timeout:  # socket.timeout
                if testing:
                    print(f"[*] Receiving ACK of '{self.udp_buffer['cmd']}' (seq# {self.udp_buffer['seq_no']}) timeout!")
                self.retransmit_udp()
                continue
            except ConnectionResetError:
                if testing:
                    print('[*] Remote server has closed!')
                continue
            if response['ack_no'] == self.udp_buffer['seq_no']:
                # print(f"[*] UDP segment: '{self.udp_buffer['cmd']}' (seq# {self.udp_buffer['seq_no']}) ACKed!")
                return response

    # check command format of entered by the user
    def _check_command(self, user_input: str) -> bool:
        cmd = user_input.split()[0]
        if cmd not in self.COMMANDS:
            print('Invalid command')
            return False
        name = r'[a-zA-Z0-9.]+'
        special = r"""~!@#$%^&*_-+=`|\(){}[]:;"'<>,.?/"""
        text = rf"""[a-zA-Z0-9. {re.escape(special)}]+"""
        pattern1 = re.compile(r'^(LST|XIT)$')
        pattern2 = re.compile(rf'^(CRT|RDT|RMV)\s({name})$')
        pattern3 = re.compile(rf'^(DWN|UPD)\s({name})\s({name})$')
        pattern4 = re.compile(rf'^(MSG)\s({name})\s({text})$')
        pattern5 = re.compile(rf'^EDT\s({name})\s(\d+)\s{text}$')   # e.g., EDT 9331 12 I have a book
        pattern6 = re.compile(rf'^DLT\s({name})\s(\d+)$')           # e.g., DLT 9331 13
        if pattern1.match(user_input) or \
                pattern2.match(user_input) or \
                pattern3.match(user_input) or \
                pattern4.match(user_input) or \
                pattern5.match(user_input) or \
                pattern6.match(user_input):
            return True
        print(f'Incorrect syntax for {cmd}')
        return False


    # the interactive interface with user
    def user_interact(self):
        while self.client_running:
            print("\nEnter one of the following commands: CRT, MSG, DLT, LST, RDT, UPD, DWN, RMV, XIT: ")
            # cmd, arg = input().strip().split()
            try:
                user_input = input()
            except KeyboardInterrupt:
                print('[!] Client stopped')
                self.send_udp('XIT')
                self.stop()
                sys.exit()
            cmd = user_input.split()[0]
            if not self._check_command(user_input):
                continue
            if cmd in ('XIT', 'LST'):
                getattr(self, f'signal_{cmd.lower()}')()  # e.g., call self.signal_xit()
            elif cmd in ('CRT', 'RDT', 'RMV', 'MSG', 'UPD', 'DWN', 'EDT', 'DLT'):
                getattr(self, f'signal_{cmd.lower()}')(user_input)  # e.g., self.signal_crt(user_input)
            else:
                print('[!] Fata error007, Invalid command format')

    # processing send & receive of 'XIT' (user exit) command
    def signal_xit(self):
        self.send_udp('XIT')
        response = self.receive_udp()
        if response['status'] == 203:
            self.stop()
        print('Goodbye')


    # processing send & receive of 'LST' (list active threads) command
    def signal_lst(self):
        self.send_udp('LST')
        response = self.receive_udp()
        if response['status'] == 204:
            print('The List of active threads:')
            print(response['msg'])
        else:  # response['status'] = 304
            print('No threads to list')


    # the prepare of signal CRT, RDT & RMV command (two-arguments command)
    def _pre_signal2(self, user_input: str, cmd: str):
        name = r'[a-zA-Z0-9.]+'
        pattern = re.compile(rf'^(CRT|RDT|RMV)\s({name})$')
        thread_title = pattern.match(user_input).group(2)
        self.send_udp(cmd, args=[thread_title])
        response = self.receive_udp()
        return response, thread_title

    # processing send & receive of 'CRT' (create thread) command
    def signal_crt(self, user_input: str):
        response, thread_title = self._pre_signal2(user_input, 'CRT')
        if response['status'] == 205:
            print(f"""Thread "{thread_title}" created""")
        else:  # response['status'] == 305
            print(f"""Thread "{thread_title}" exists""")

    # processing send & receive of 'RDT' (read thread) command
    def signal_rdt(self, user_input: str):
        response, thread_title = self._pre_signal2(user_input, 'RDT')
        if response['status'] == 206:
            if not response['msg']:
                print(f"""Thread "{thread_title}" is empty""")
            else:
                print(response['msg'])
        else:  # response['status'] == 206
            print(f"""Thread "{thread_title}" does not exist""")


    # processing send & receive of 'RMV' (remove thread) command
    def signal_rmv(self, user_input: str):
        response, thread_title = self._pre_signal2(user_input, 'RMV')
        if response['status'] == 207:
            # print(f"""Thread "{thread_title}" removed""")
            print(f'The thread has been removed')
        elif response['status'] == 307:
            print(response['msg'])
        else:  # 107
            print(f"[!] Thread '{thread_title}' cannot be removed (due to file system errors)")


    # signal MSG prepare
    def _pre_signal_msg(self, user_input: str):
        name = r'[a-zA-Z0-9.]+'
        # text = r'[a-zA-Z0-9. ]+'
        special = r"""~!@#$%^&*_-+=`|\(){}[]:;"'<>,.?/"""
        text = rf"""[a-zA-Z0-9. {re.escape(special)}]+"""
        pattern = re.compile(rf'^(MSG)\s({name})\s({text})$')
        match = pattern.match(user_input)
        thread_title, msg = match.group(2), match.group(3)
        self.send_udp('MSG', args=[thread_title, msg])
        response = self.receive_udp()
        return response, thread_title


    # processing send & receive of 'MSG' (post a message on thread) command
    def signal_msg(self, user_input: str):
        response, thread_title = self._pre_signal_msg(user_input)
        if response['status'] == 208:  # 208 MSG. Post message successfully
            print(f"""Message posted to "{thread_title}" thread""")
        elif response['status'] == 308:  # 308 MSG. Post message error (thread doesn't exist)
            print(f"Incorrect thread '{thread_title}' specified")
            # print(f"Failed to post (thread '{thread_title}' does not exist)")
        else:  # 108 MSG. Write thread file error!
            print(f"MSG. Write thread file error!")


    # signal UPD|DWN prepare (3-args command)
    def _pre_signal3(self, user_input: str, cmd: str):
        name = r'[a-zA-Z0-9.]+'
        pattern = re.compile(rf'^(DWN|UPD)\s({name})\s({name})$')
        match = pattern.match(user_input)
        # print(f'[Testing...] match.groups(): {match.groups()}')
        thread_title, file_name = match.group(2), match.group(3)
        self.send_udp(cmd, args=[thread_title, file_name])              # send UDP segment
        response = self.receive_udp()                                   # receive UDP segment
        return response, thread_title, file_name


    # clear the stop_uploading status
    def _stop_uploading(self):
        self._uploading = False


    # clear the stop_downloading status
    def _stop_downloading(self):
        self._downloading = False

    # cleanup after file transfer is complete
    def _clear_file_transfer_state(self):
        self.upload_success.clear()
        self.upload_failure.clear()
        self.download_success.clear()
        self.download_failure.clear()
        self.uploading = False
        self.downloading = False


    # check if the file on disk is available
    @staticmethod
    def upload_file_check(file_name: str):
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


    # processing send & receive of 'UPD' (uploading a file to thread) command
    def signal_upd(self, user_input: str):
        response, thread_title, file_name = self._pre_signal3(user_input, 'UPD')

        # check if the file on disk is available
        if not Client.upload_file_check(file_name):
            return

        # UPD 309. Upload file error
        if response['status'] == 309:
            print(f"{response['msg']}")
            return

        # UPD 209. Upload file started
        tcp_upload_thread = Thread(                 # file uploading through TCP Thread
            target = self.upload_file_thread,
            args = (file_name,)
        )
        tcp_upload_thread.start()
        progress_bar_len = 2                        # used to show uploading signs: >>>>>>>>>
        self._uploading = True
        while self._uploading:
            time.sleep(0.05)
            if self.upload_success.is_set():
                print(f'"{file_name}" uploaded to "{thread_title}" thread')
                self._clear_file_transfer_state()
                break
            if self.upload_failure.is_set():
                print(f'[!] File "{file_name}" uploading failed')
                self._clear_file_transfer_state()
                break
            # print(f'\r"{file_name}" is uploading {">>" * (progress_bar_len % 40)}')  # 311 file uploading
            progress_bar_len += 2


    # file uploading thread
    def upload_file_thread(self, args: str):
        file_name = args
        try:
            with socket(AF_INET, SOCK_STREAM) as sock:
                sock.connect(self.server_address)
                with open(file_name, 'rb') as f:
                    while True:
                        data = f.read(1024)
                        if not data: break
                        sock.sendall(data)
                # print(f'[*] Client: file "{file_name}" uploaded')
            if testing:
                print("[*] Client TCP connection closed")
            self.upload_success.set()                                    # notify main UDP thread of the success
            return
        except FileNotFoundError:
            print(f'[!] File "{file_name}" does not exist')
        except ConnectionRefusedError:
            print(f'[!] UPD. Connection refused')
        except Exception as e:
            print(f'[!] DWN. unexpected error: {e}')
        print("[!] Client TCP connection closed")
        self.upload_failure.set()



    # processing send & receive of 'DWN' (download a file from the thread) command
    def signal_dwn(self, user_input: str):
        response, thread_title, file_name = self._pre_signal3(user_input, 'DWN')
        if response['status'] == 310:                   # DWN. Download file error (thread/file doesn't exist)
            print(f"{response['msg']}")
        else:                                           # DWN 210. Download file started
            tcp_download_thread = Thread(               # file downloading through TCP Thread
                target = self.download_file_thread,
                args = (file_name,)
            )
            tcp_download_thread.start()
            progress_bar_len = 2                        # used to show downloading progress bar: <<<<<<<<<<<<
            self._downloading = True
            while self._downloading:
                time.sleep(0.05)
                if self.download_success.is_set():
                    print(f'"{file_name}" successfully downloaded')
                    self._clear_file_transfer_state()
                    break
                if self.download_failure.is_set():
                    print(f'[!] File "{file_name}" downloading failed')
                    self._clear_file_transfer_state()
                    break
                # print(f'\r"{file_name}" is downloading {"<<" * (progress_bar_len % 40)}')
                progress_bar_len += 2

    # file downloading thread
    def download_file_thread(self, args: str):
        file_name = args
        try:
            with socket(AF_INET, SOCK_STREAM) as sock:
                sock.connect(self.server_address)
                with open(file_name, 'wb') as f:
                    while True:
                        data = sock.recv(1024)
                        if not data: break
                        f.write(data)
            # print(f'[*] Client: file "{file_name}" downloaded')
            if testing:
                print("[*] Client TCP connection closed")
            self.download_success.set()                                 # notify main UDP thread of the success
            return
        except ConnectionRefusedError:
            print(f'[*] DWN. Connection refused')
        except Exception as e:
            print(f'[*] DWN. unexpected error: {e}')
        print("[*] Client TCP connection closed")
        self.download_failure.set()


    # prepare of signal_edt
    def _pre_signal_edt(self, user_input: str):
        name = r'[a-zA-Z0-9.]+'
        special = r"""~!@#$%^&*_-+=`|\(){}[]:;"'<>,.?/"""
        text = rf"""[a-zA-Z0-9. {re.escape(special)}]+"""
        pattern = re.compile(rf'^(EDT)\s({name})\s(\d+)\s({text})$')              # e.g., EDT 9331 12 I have a book
        match = pattern.match(user_input)
        thread_title, msg_num, msg = match.group(2), match.group(3), match.group(4)
        self.send_udp('EDT', args=[thread_title, msg_num], message = msg)          # send UDP segment
        response = self.receive_udp()                                         # receive UDP segment
        return response


    # processing send & receive of 'EDT' (edit a message in the thread) command
    def signal_edt(self, user_input: str):
        response = self._pre_signal_edt(user_input)
        if response['status'] == 312:                       # EDT. The message belongs to another user and cannot be edited (or other reason)
            print(f"{response['msg']}")
        else:                                               # EDT 212. The message has been edited.
            print(f'The message has been edited')


    # prepare of signal_dlt
    def _pre_signal_dlt(self, user_input: str):
        name = r'[a-zA-Z0-9.]+'
        pattern = re.compile(rf'^(DLT)\s({name})\s(\d+)$')  # e.g., DLT 9331 13
        match = pattern.match(user_input)
        thread_title, msg_num = match.group(2), match.group(3)
        self.send_udp('DLT', args=[thread_title, msg_num])
        response = self.receive_udp()
        return response


    # processing send & receive of 'DLT' (delete a message in the thread) command
    def signal_dlt(self, user_input: str):
        response = self._pre_signal_dlt(user_input)
        if response['status'] == 313:           # EDT. The message belongs to another user and cannot be deleted (or other reason)
            print(f"{response['msg']}")
        else:  # EDT 213. The message has been deleted.
            print(f'The message has been deleted')



def main():
    client = Client()
    client.start()


if __name__ == '__main__':
    testing = False             # set it to True to print some useful information for testing purpose
    main()
