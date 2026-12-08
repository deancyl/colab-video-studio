' ==========================================
' colab-video-gui - Silent GUI Launcher
' Pure ASCII encoding for 100% Windows WSH compatibility
' ==========================================
Option Explicit

Dim WshShell, fso, scriptDir, venvPythonW, mainPy, pyPath, mainPath, cmd

Set WshShell = CreateObject("WScript.Shell")
Set fso = CreateObject("Scripting.FileSystemObject")

scriptDir = fso.GetParentFolderName(WScript.ScriptFullName)
venvPythonW = scriptDir & "\.venv\Scripts\pythonw.exe"
mainPy = scriptDir & "\src\main.py"

If Not fso.FileExists(venvPythonW) Then
    venvPythonW = scriptDir & "\.venv\Scripts\python.exe"
End If

If Not fso.FileExists(venvPythonW) Then
    MsgBox "Virtual environment (.venv) not found. Please run install.ps1 first.", vbExclamation, "Colab Video Studio"
    WScript.Quit 1
End If

If Not fso.FileExists(mainPy) Then
    MsgBox "Main entry script src\main.py not found.", vbCritical, "Colab Video Studio"
    WScript.Quit 1
End If

WshShell.CurrentDirectory = scriptDir

pyPath = fso.GetFile(venvPythonW).ShortPath
mainPath = fso.GetFile(mainPy).ShortPath
If pyPath = "" Then pyPath = venvPythonW
If mainPath = "" Then mainPath = mainPy

cmd = Chr(34) & pyPath & Chr(34) & " " & Chr(34) & mainPath & Chr(34)
WshShell.Run cmd, 0, False
